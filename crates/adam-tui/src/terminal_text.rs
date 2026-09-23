//! Port of eve's `cli/ui/terminal-text.ts`: terminal-cell measurement, clipping and wrapping.
//!
//! eve measures strings that already contain ANSI, so it must tokenize escape sequences out of
//! the way first. adam carries style structurally on [`Span`]s, so there are no escapes inside
//! the text and measurement is a pure grapheme walk — but the *geometry* is eve's, character for
//! character: tabs are four cells, C0/C1 controls are zero, the same zero-width and wide ranges
//! apply, emoji-presentation clusters are at least two cells, and wrapping breaks on the last
//! space that fits with a hard cut for unbreakable runs.

use ratatui::text::{Line, Span};
use unicode_segmentation::UnicodeSegmentation;

/// eve's `codePointWidth`.
#[must_use]
pub fn code_point_width(code_point: u32) -> usize {
    if code_point == 0x09 {
        return 4;
    }
    if code_point < 0x20 || (0x7f..0xa0).contains(&code_point) {
        return 0;
    }
    if is_zero_width_code_point(code_point) {
        return 0;
    }
    if is_wide_code_point(code_point) { 2 } else { 1 }
}

/// eve's `isUnsafeTerminalControlCodePoint`.
#[must_use]
pub fn is_unsafe_terminal_control_code_point(code_point: u32) -> bool {
    (0x00..=0x08).contains(&code_point)
        || (0x0b..=0x1f).contains(&code_point)
        || (0x7f..=0x9f).contains(&code_point)
}

/// eve's `isZeroWidthCodePoint`.
#[must_use]
pub fn is_zero_width_code_point(code_point: u32) -> bool {
    matches!(code_point,
        0x0300..=0x036f
        | 0x0483..=0x0489
        | 0x0591..=0x05bd
        | 0x05bf
        | 0x05c1..=0x05c2
        | 0x05c4..=0x05c5
        | 0x05c7
        | 0x0610..=0x061a
        | 0x064b..=0x065f
        | 0x0670
        | 0x06d6..=0x06dc
        | 0x06df..=0x06e4
        | 0x06e7..=0x06e8
        | 0x06ea..=0x06ed
        | 0x0711
        | 0x0730..=0x074a
        | 0x07a6..=0x07b0
        | 0x07eb..=0x07f3
        | 0x0816..=0x0819
        | 0x081b..=0x0823
        | 0x0825..=0x0827
        | 0x0829..=0x082d
        | 0x0859..=0x085b
        | 0x08d3..=0x0902
        | 0x093a
        | 0x093c
        | 0x0941..=0x0948
        | 0x094d
        | 0x0951..=0x0957
        | 0x200d
        | 0xfe00..=0xfe0f
        | 0xe0100..=0xe01ef)
}

/// eve's `isWideCodePoint`.
#[must_use]
pub fn is_wide_code_point(code_point: u32) -> bool {
    code_point >= 0x1100
        && (code_point <= 0x115f
            || code_point == 0x2329
            || code_point == 0x232a
            || ((0x2e80..=0xa4cf).contains(&code_point) && code_point != 0x303f)
            || (0xac00..=0xd7a3).contains(&code_point)
            || (0xf900..=0xfaff).contains(&code_point)
            || (0xfe10..=0xfe19).contains(&code_point)
            || (0xfe30..=0xfe6f).contains(&code_point)
            || (0xff00..=0xff60).contains(&code_point)
            || (0xffe0..=0xffe6).contains(&code_point)
            || (0x1f300..=0x1f64f).contains(&code_point)
            || (0x1f900..=0x1f9ff).contains(&code_point)
            || (0x20000..=0x3fffd).contains(&code_point))
}

/// Whether a code point has `Emoji_Presentation` — approximated by the same ranges eve's
/// `\p{Emoji_Presentation}` covers for the glyphs the TUI actually renders.
fn is_emoji_presentation(code_point: u32) -> bool {
    matches!(code_point,
        0x231a..=0x231b
        | 0x23e9..=0x23ec
        | 0x23f0
        | 0x23f3
        | 0x25fd..=0x25fe
        | 0x2614..=0x2615
        | 0x2648..=0x2653
        | 0x267f
        | 0x2693
        | 0x26a1
        | 0x26aa..=0x26ab
        | 0x26bd..=0x26be
        | 0x26c4..=0x26c5
        | 0x26ce
        | 0x26d4
        | 0x26ea
        | 0x26f2..=0x26f3
        | 0x26f5
        | 0x26fa
        | 0x26fd
        | 0x2705
        | 0x270a..=0x270b
        | 0x2728
        | 0x274c
        | 0x274e
        | 0x2753..=0x2755
        | 0x2757
        | 0x2795..=0x2797
        | 0x27b0
        | 0x27bf
        | 0x2b1b..=0x2b1c
        | 0x2b50
        | 0x2b55
        | 0x1f004
        | 0x1f0cf
        | 0x1f18e
        | 0x1f191..=0x1f19a
        | 0x1f1e6..=0x1f1ff
        | 0x1f201
        | 0x1f21a
        | 0x1f22f
        | 0x1f232..=0x1f236
        | 0x1f238..=0x1f23a
        | 0x1f250..=0x1f251
        | 0x1f300..=0x1f320
        | 0x1f32d..=0x1f335
        | 0x1f337..=0x1f37c
        | 0x1f37e..=0x1f393
        | 0x1f3a0..=0x1f3ca
        | 0x1f3cf..=0x1f3d3
        | 0x1f3e0..=0x1f3f0
        | 0x1f3f4
        | 0x1f3f8..=0x1f43e
        | 0x1f440
        | 0x1f442..=0x1f4fc
        | 0x1f4ff..=0x1f53d
        | 0x1f54b..=0x1f54e
        | 0x1f550..=0x1f567
        | 0x1f57a
        | 0x1f595..=0x1f596
        | 0x1f5a4
        | 0x1f5fb..=0x1f64f
        | 0x1f680..=0x1f6c5
        | 0x1f6cc
        | 0x1f6d0..=0x1f6d2
        | 0x1f6d5..=0x1f6d7
        | 0x1f6eb..=0x1f6ec
        | 0x1f6f4..=0x1f6fc
        | 0x1f7e0..=0x1f7eb
        | 0x1f90c..=0x1f93a
        | 0x1f93c..=0x1f945
        | 0x1f947..=0x1f9ff
        | 0x1fa70..=0x1faff)
}

/// Whether a code point is `Extended_Pictographic` — the broader set eve pairs with U+FE0F.
fn is_extended_pictographic(code_point: u32) -> bool {
    is_emoji_presentation(code_point)
        || matches!(code_point,
            0x00a9 | 0x00ae
            | 0x203c | 0x2049
            | 0x2122 | 0x2139
            | 0x2194..=0x21aa
            | 0x2328
            | 0x23cf..=0x23fa
            | 0x24c2
            | 0x25aa..=0x25fc
            | 0x2600..=0x27bf
            | 0x2934..=0x2935
            | 0x2b05..=0x2b07
            | 0x3030 | 0x303d
            | 0x3297 | 0x3299
            | 0x1f000..=0x1faff)
}

/// eve's `terminalGraphemeWidth`.
#[must_use]
pub fn grapheme_width(grapheme: &str) -> usize {
    let mut width = 0usize;
    for character in grapheme.chars() {
        width = width.max(code_point_width(character as u32));
    }
    let has_variation_selector = grapheme.contains('\u{fe0f}');
    let keycap = {
        let mut chars = grapheme.chars();
        let first = chars.next();
        let rest: String = chars.collect();
        first.is_some_and(|c| c == '#' || c == '*' || c.is_ascii_digit())
            && (rest == "\u{20e3}" || rest == "\u{fe0f}\u{20e3}")
    };
    let emoji_presentation = grapheme.chars().any(|c| is_emoji_presentation(c as u32))
        || keycap
        || (has_variation_selector && grapheme.chars().any(|c| is_extended_pictographic(c as u32)));
    if emoji_presentation {
        width.max(2)
    } else {
        width
    }
}

/// eve's `stripTerminalControls`: drops C0/C1 controls that could corrupt the frame.
#[must_use]
pub fn strip_terminal_controls(input: &str) -> String {
    input
        .chars()
        .filter(|character| !is_unsafe_terminal_control_code_point(*character as u32))
        .collect()
}

/// eve's `stripAnsi` followed by [`strip_terminal_controls`]: removes complete CSI/OSC/DCS
/// escape sequences (so no parameter bytes like `[1m` survive), then any stray controls.
#[must_use]
pub fn strip_ansi(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    let mut chars = input.chars().peekable();
    while let Some(character) = chars.next() {
        match character {
            '\u{1b}' => match chars.peek() {
                Some('[') => {
                    chars.next();
                    // CSI: parameter and intermediate bytes, then one final byte.
                    for next in chars.by_ref() {
                        if ('\u{40}'..='\u{7e}').contains(&next) {
                            break;
                        }
                    }
                }
                Some(']' | 'P' | '_' | '^') => {
                    chars.next();
                    // OSC/DCS/APC/PM: up to BEL or ST (`ESC \\`).
                    while let Some(next) = chars.next() {
                        if next == '\u{7}' {
                            break;
                        }
                        if next == '\u{1b}' && chars.peek() == Some(&'\\') {
                            chars.next();
                            break;
                        }
                    }
                }
                _ => {
                    chars.next();
                }
            },
            '\u{9b}' => {
                for next in chars.by_ref() {
                    if ('\u{40}'..='\u{7e}').contains(&next) {
                        break;
                    }
                }
            }
            other => out.push(other),
        }
    }
    strip_terminal_controls(&out)
}

/// eve's `visibleLength`, for plain text.
#[must_use]
pub fn visible_length(input: &str) -> usize {
    input.graphemes(true).map(grapheme_width).sum()
}

/// eve's `visibleLength`, for a styled line.
#[must_use]
pub fn line_width(line: &Line<'_>) -> usize {
    line.spans
        .iter()
        .map(|span| visible_length(span.content.as_ref()))
        .sum()
}

/// eve's `inputTextWidth`: terminal-cell width of editor text, one grapheme cluster at a time.
#[must_use]
pub fn input_text_width(input: &str) -> usize {
    visible_length(input)
}

/// eve's `renderInputText`: expands editor tabs to the same fixed four cells
/// [`input_text_width`] measures.
#[must_use]
pub fn render_input_text(input: &str) -> String {
    input.replace('\t', "    ")
}

/// eve's `offsetAtVisibleColumn`: the byte offset at or immediately before a terminal column.
///
/// Graphemes stay intact even when the requested column falls inside a wide one.
#[must_use]
pub fn offset_at_visible_column(input: &str, column: usize) -> usize {
    if column == 0 {
        return 0;
    }
    let mut visible = 0usize;
    for (start, grapheme) in input.grapheme_indices(true) {
        let next = visible + grapheme_width(grapheme);
        if next > column {
            return start;
        }
        if next == column {
            return start + grapheme.len();
        }
        visible = next;
    }
    input.len()
}

/// eve's `sliceVisible`, for a styled line: the prefix of `line` occupying at most `width` cells
/// starting at cell `from`, never splitting a grapheme.
#[must_use]
pub fn slice_visible(line: &Line<'_>, from: usize, width: usize) -> Line<'static> {
    if width == 0 {
        return Line::default().style(line.style);
    }
    let mut spans: Vec<Span<'static>> = Vec::new();
    let mut consumed = 0usize;
    let mut taken = 0usize;
    for span in &line.spans {
        if taken >= width {
            break;
        }
        let mut text = String::new();
        for grapheme in span.content.as_ref().graphemes(true) {
            let cells = grapheme_width(grapheme);
            if consumed + cells <= from {
                consumed += cells;
                continue;
            }
            if cells > 0 && taken + cells > width {
                taken = width;
                break;
            }
            text.push_str(grapheme);
            consumed += cells;
            taken += cells;
        }
        if !text.is_empty() {
            spans.push(Span::styled(text, span.style));
        }
    }
    Line::from(spans).style(line.style)
}

/// eve's `clipVisible`: clips a styled line to `width` cells at grapheme boundaries.
#[must_use]
pub fn clip_visible(line: &Line<'_>, width: usize) -> Line<'static> {
    if line_width(line) <= width {
        return clone_line(line);
    }
    slice_visible(line, 0, width)
}

/// Clips and then pads `line` to exactly `width` cells.
#[must_use]
pub fn fit_visible(line: &Line<'_>, width: usize) -> Line<'static> {
    let mut clipped = clip_visible(line, width);
    let pad = width.saturating_sub(line_width(&clipped));
    if pad > 0 {
        clipped.spans.push(Span::raw(" ".repeat(pad)));
    }
    clipped
}

/// A `'static` clone of `line`.
#[must_use]
pub fn clone_line(line: &Line<'_>) -> Line<'static> {
    Line::from(
        line.spans
            .iter()
            .map(|span| Span::styled(span.content.to_string(), span.style))
            .collect::<Vec<_>>(),
    )
    .style(line.style)
}

/// eve's `wrapVisibleLine`: word-wraps one logical line to `width` visible columns, preserving
/// styling and never splitting inside a grapheme.
///
/// Breaks on the last space that fits; falls back to a hard cut for unbreakable runs.
#[must_use]
pub fn wrap_visible_line(line: &Line<'_>, width: usize) -> Vec<Line<'static>> {
    if width == 0 {
        return vec![clone_line(line)];
    }
    let units = units_of(line);
    let total: usize = units.iter().map(|unit| unit.width).sum();
    if total <= width {
        return vec![clone_line(line)];
    }

    let mut rows: Vec<Line<'static>> = Vec::new();
    let mut index = 0usize;
    let mut remaining = total;
    while remaining > width {
        let break_at = find_visible_break_point(&units, index, width);
        let end = index + break_at;
        rows.push(trim_end(&units[index..end], line.style));
        for unit in &units[index..end] {
            remaining -= unit.width;
        }
        index = end;
        while index < units.len() && units[index].text.trim_start().is_empty() {
            remaining -= units[index].width;
            index += 1;
        }
    }
    if index < units.len() || rows.is_empty() {
        rows.push(row_of(&units[index..], line.style));
    }
    rows
}

/// eve's `findVisibleBreakPoint`, in unit counts rather than UTF-16 offsets.
fn find_visible_break_point(units: &[TextUnit], from: usize, width: usize) -> usize {
    // The last space that fits in `width + 1` cells.
    let mut visible = 0usize;
    let mut last_space: Option<usize> = None;
    let mut count = 0usize;
    for unit in &units[from..] {
        if visible + unit.width > width + 1 {
            break;
        }
        visible += unit.width;
        count += 1;
        if unit.text == " " {
            last_space = Some(count - 1);
        }
    }
    if let Some(space) = last_space
        && space > 0
    {
        return space;
    }

    // Hard cut at exactly `width` cells.
    let mut visible = 0usize;
    let mut hard = 0usize;
    for unit in &units[from..] {
        if unit.width > 0 && visible + unit.width > width {
            break;
        }
        visible += unit.width;
        hard += 1;
    }
    if visible > 0 {
        return hard;
    }

    // Nothing fits: take up to the next visible unit so progress is guaranteed.
    let mut offset = 0usize;
    let mut found_visible = false;
    for unit in &units[from..] {
        if found_visible && unit.width > 0 {
            return offset;
        }
        offset += 1;
        if unit.width > 0 {
            found_visible = true;
        }
    }
    offset
}

#[derive(Clone, Debug)]
struct TextUnit {
    text: String,
    width: usize,
    style: ratatui::style::Style,
}

fn units_of(line: &Line<'_>) -> Vec<TextUnit> {
    let mut units = Vec::new();
    for span in &line.spans {
        for grapheme in span.content.as_ref().graphemes(true) {
            units.push(TextUnit {
                text: grapheme.to_string(),
                width: grapheme_width(grapheme),
                style: span.style,
            });
        }
    }
    units
}

fn row_of(units: &[TextUnit], style: ratatui::style::Style) -> Line<'static> {
    let mut spans: Vec<Span<'static>> = Vec::new();
    for unit in units {
        match spans.last_mut() {
            Some(last) if last.style == unit.style => {
                let mut text = last.content.to_string();
                text.push_str(&unit.text);
                *last = Span::styled(text, unit.style);
            }
            _ => spans.push(Span::styled(unit.text.clone(), unit.style)),
        }
    }
    Line::from(spans).style(style)
}

fn trim_end(units: &[TextUnit], style: ratatui::style::Style) -> Line<'static> {
    let end = units
        .iter()
        .rposition(|unit| !unit.text.trim().is_empty())
        .map_or(0, |position| position + 1);
    row_of(&units[..end], style)
}

/// Input to [`render_input_with_block_cursor`].
#[derive(Clone, Debug)]
pub struct BlockCursorInput<'a> {
    /// Text before the cursor.
    pub before: &'a str,
    /// The character under the cursor (empty at end of line).
    pub under: &'a str,
    /// Text after the cursor.
    pub after: &'a str,
    /// Whether the cursor is currently visible (it blinks).
    pub visible: bool,
    /// The style ordinary editor text carries.
    pub text_style: ratatui::style::Style,
    /// The style the inverted cursor cell carries.
    pub cursor_style: ratatui::style::Style,
}

/// eve's `renderInputWithBlockCursor`: draws a blinking block cursor without inserting or
/// removing a terminal cell.
#[must_use]
pub fn render_input_with_block_cursor(input: &BlockCursorInput<'_>) -> Vec<Span<'static>> {
    let cursor_text = if input.under.is_empty() {
        " "
    } else {
        input.under
    };
    let cursor_span = if input.visible {
        Span::styled(render_input_text(cursor_text), input.cursor_style)
    } else {
        Span::styled(render_input_text(cursor_text), input.text_style)
    };
    let mut spans = Vec::with_capacity(3);
    if !input.before.is_empty() {
        spans.push(Span::styled(
            render_input_text(input.before),
            input.text_style,
        ));
    }
    spans.push(cursor_span);
    if !input.after.is_empty() {
        spans.push(Span::styled(
            render_input_text(input.after),
            input.text_style,
        ));
    }
    spans
}

#[cfg(test)]
mod tests {
    use super::*;
    use ratatui::style::{Color, Style};

    #[test]
    fn tabs_are_four_cells_and_controls_are_zero() {
        assert_eq!(visible_length("\t"), 4);
        assert_eq!(visible_length("a\u{7}b"), 2);
        assert_eq!(visible_length("e\u{301}"), 1);
    }

    #[test]
    fn wide_and_emoji_clusters_are_two_cells() {
        assert_eq!(visible_length("漢"), 2);
        assert_eq!(visible_length("✅"), 2);
        assert_eq!(visible_length("1\u{fe0f}\u{20e3}"), 2);
        assert_eq!(visible_length("abc"), 3);
    }

    #[test]
    fn strip_terminal_controls_keeps_printables_and_newlines() {
        assert_eq!(strip_terminal_controls("a\u{1}b\nc"), "ab\nc");
    }

    #[test]
    fn clipping_never_splits_a_wide_grapheme() {
        let line = Line::from("漢字");
        assert_eq!(line_width(&clip_visible(&line, 3)), 2);
        assert_eq!(clip_visible(&line, 3).spans[0].content.as_ref(), "漢");
        assert_eq!(line_width(&clip_visible(&line, 4)), 4);
    }

    #[test]
    fn clipping_preserves_span_styles() {
        let line = Line::from(vec![
            Span::styled("ab", Style::new().fg(Color::Red)),
            Span::styled("cd", Style::new().fg(Color::Green)),
        ]);
        let clipped = clip_visible(&line, 3);
        assert_eq!(clipped.spans.len(), 2);
        assert_eq!(clipped.spans[0].content.as_ref(), "ab");
        assert_eq!(clipped.spans[1].content.as_ref(), "c");
        assert_eq!(clipped.spans[1].style, Style::new().fg(Color::Green));
    }

    #[test]
    fn fit_pads_to_exactly_width() {
        assert_eq!(line_width(&fit_visible(&Line::from("ab"), 5)), 5);
        assert_eq!(line_width(&fit_visible(&Line::from("abcdef"), 5)), 5);
    }

    #[test]
    fn wrapping_breaks_on_the_last_space_that_fits() {
        let rows = wrap_visible_line(&Line::from("the quick brown fox"), 10);
        let texts: Vec<String> = rows.iter().map(|row| row.to_string()).collect();
        assert_eq!(texts, vec!["the quick", "brown fox"]);
    }

    #[test]
    fn wrapping_hard_cuts_unbreakable_runs() {
        let rows = wrap_visible_line(&Line::from("aaaaaaaaaaaa"), 5);
        let texts: Vec<String> = rows.iter().map(|row| row.to_string()).collect();
        assert_eq!(texts, vec!["aaaaa", "aaaaa", "aa"]);
    }

    #[test]
    fn wrapping_short_lines_is_identity() {
        let rows = wrap_visible_line(&Line::from("short"), 40);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].to_string(), "short");
    }

    #[test]
    fn offsets_land_on_grapheme_boundaries() {
        assert_eq!(offset_at_visible_column("漢字", 0), 0);
        assert_eq!(offset_at_visible_column("漢字", 1), 0);
        assert_eq!(offset_at_visible_column("漢字", 2), 3);
        assert_eq!(offset_at_visible_column("漢字", 9), 6);
    }

    #[test]
    fn block_cursor_keeps_the_cell_count() {
        let spans = render_input_with_block_cursor(&BlockCursorInput {
            before: "ab",
            under: "c",
            after: "d",
            visible: true,
            text_style: Style::reset(),
            cursor_style: Style::new().add_modifier(ratatui::style::Modifier::REVERSED),
        });
        let line = Line::from(spans);
        assert_eq!(line_width(&line), 4);
        assert_eq!(line.to_string(), "abcd");

        let at_end = render_input_with_block_cursor(&BlockCursorInput {
            before: "abc",
            under: "",
            after: "",
            visible: false,
            text_style: Style::reset(),
            cursor_style: Style::reset(),
        });
        assert_eq!(Line::from(at_end).to_string(), "abc ");
    }

    #[test]
    fn render_input_text_expands_tabs() {
        assert_eq!(render_input_text("a\tb"), "a    b");
    }
}
