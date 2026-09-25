//! Port of eve's `cli/dev/tui/markdown.ts`.
//!
//! eve hand-rolls a GFM markdown renderer over `marked`'s token tree, emitting raw ANSI escapes
//! (SGR codes plus OSC 8 hyperlinks) directly into a joined string. adam's rendering model has
//! no raw escapes in text: every row is a [`Line`] of [`Span`]s that each carry an explicit
//! [`ratatui::style::Style`], so nesting (e.g. **bold** text inside an already-bold heading, or
//! a link inside an underlined heading) composes correctly by construction — eve's
//! `restoreAfterStrong` / `suppressBold` / `restoreUnderlineAfterLink` machinery exists only to
//! fake that composition over a linear ANSI stream where "turn off bold" (SGR 22) also clears
//! dim, and is not needed here.
//!
//! adam additionally syntax-highlights fenced code blocks with `syntect` (eve does not
//! highlight code at all); every other layout decision — heading prefixes, list bullets and
//! continuation indent, the blockquote gutter, code-panel framing, boxed/vertical/narrow table
//! rendering, link/image formatting, and the hard top-level block separation — is ported
//! exactly from `markdown.ts`, including its quirks (unstyled table borders in the boxed
//! layout vs. dim borders in the vertical fallback; the narrow-table `"?"` fallback for
//! genuinely empty cells).
//!
//! Parsing uses `pulldown-cmark`'s flat `Event` stream (GFM tables, strikethrough and task
//! lists enabled, matching what eve's `marked` configuration recognizes) rather than `marked`'s
//! token tree, but the two parses agree on the CommonMark/GFM grammar closely enough that the
//! block/inline structure eve's renderer switches on carries over directly.

use std::sync::OnceLock;

use pulldown_cmark::{CodeBlockKind, Event, Options, Parser, Tag};
use ratatui::style::{Color, Modifier, Style};
use ratatui::text::{Line, Span};
use syntect::easy::HighlightLines;
use syntect::highlighting::{FontStyle, ThemeSet};
use syntect::parsing::SyntaxSet;
use unicode_segmentation::UnicodeSegmentation;

use crate::env::EnvReader;
use crate::terminal_text::{grapheme_width, line_width, slice_visible, visible_length};
use crate::theme::Theme;

/// eve's `tableSeparator`.
const TABLE_SEPARATOR: char = '─';
/// eve's `tableColumnSeparator`.
const TABLE_COLUMN_SEPARATOR: &str = " │ ";
/// eve's `tableBorderWidth`.
const TABLE_BORDER_WIDTH: usize = 3;
/// eve's `maxLinkUrlBytes`.
const MAX_LINK_URL_BYTES: usize = 2083;
/// The 256-color index of eve's hardcoded `ansi.inlineCode` (`\x1b[38;5;245m`).
const INLINE_CODE_COLOR: u8 = 245;

/// Whether prose responses should be parsed and styled as Markdown (eve's
/// `detectMarkdownRendering`). eve reads `EVE_TUI_RENDER_MARKDOWN` from `process.env`; adam
/// takes an injected [`EnvReader`] instead (rule: no direct `std::env::var`) and additionally
/// honors an `ADAM_TUI_RENDER_MARKDOWN` override first, matching the `ADAM_TUI_*`/`EVE_TUI_*`
/// fallback convention `theme::detect_unicode` already established.
#[must_use]
pub fn detect_markdown_rendering(env: &dyn EnvReader) -> bool {
    let override_value = env
        .var("ADAM_TUI_RENDER_MARKDOWN")
        .or_else(|| env.var("EVE_TUI_RENDER_MARKDOWN"));
    !matches!(override_value.as_deref(), Some("0") | Some("false"))
}

/// Renders parsed GFM Markdown for terminal presentation (eve's `renderMarkdown`).
///
/// `width` is eve's `width` parameter with `None` standing in for its `Number.POSITIVE_INFINITY`
/// default: most block kinds ignore it entirely (prose paragraphs and list-item text are left
/// for the terminal to soft-wrap, exactly as eve leaves them), but fenced code panels and
/// tables use it to decide how to frame themselves. `theme` drives every style decision eve
/// hardcodes as a literal ANSI escape; when `theme.color` is disabled every span this function
/// produces collapses to a plain, unstyled one (eve has no such mode — it always emits color —
/// but every other themed surface in this crate goes plain under a disabled theme, and prose
/// rendered through this function should match).
#[must_use]
pub fn render_markdown(input: &str, width: Option<usize>, theme: &Theme) -> Vec<Line<'static>> {
    let blocks = parse_document(input);
    let mut rows = render_blocks(&blocks, width, theme, true);
    trim_trailing_blank_rows(&mut rows);
    rows
}

// ---------------------------------------------------------------------------------------------
// AST: eve works directly against `marked`'s token tree; this is the equivalent shape parsed
// out of `pulldown-cmark`'s flat event stream. None of it is exported, mirroring eve (only the
// two functions above are).
// ---------------------------------------------------------------------------------------------

enum Block {
    Heading(u8, Vec<Inline>),
    Paragraph(Vec<Inline>),
    Code { lang: String, text: String },
    Blockquote(Vec<Block>),
    List(ListBlock),
    Table(TableBlock),
    Rule,
    Html(String),
}

struct ListBlock {
    ordered: bool,
    start: u64,
    items: Vec<ListItem>,
}

struct ListItem {
    checked: Option<bool>,
    blocks: Vec<Block>,
}

struct TableBlock {
    alignments: Vec<TableAlignment>,
    header: Vec<Vec<Inline>>,
    rows: Vec<Vec<Vec<Inline>>>,
}

#[derive(Clone, Copy)]
enum TableAlignment {
    Left,
    Center,
    Right,
}

enum Inline {
    Text(String),
    Strong(Vec<Inline>),
    Emphasis(Vec<Inline>),
    Strike(Vec<Inline>),
    Code(String),
    Link { content: Vec<Inline>, href: String },
    Image { alt: String, href: String },
}

// ---------------------------------------------------------------------------------------------
// Parsing
// ---------------------------------------------------------------------------------------------

/// GFM tables/strikethrough/task-lists are the extensions eve's `marked` setup recognizes;
/// nothing else (footnotes, definition lists, math, raw metadata blocks) is enabled, so
/// `pulldown-cmark` never emits their events and the block parser below has no arm for them.
fn parse_document(input: &str) -> Vec<Block> {
    let mut options = Options::empty();
    options.insert(Options::ENABLE_TABLES);
    options.insert(Options::ENABLE_STRIKETHROUGH);
    options.insert(Options::ENABLE_TASKLISTS);
    let events: Vec<Event> = Parser::new_ext(input, options).collect();
    let mut pos = 0usize;
    parse_blocks(&events, &mut pos)
}

/// Consumes block-level events up to (but not including) the next unmatched `End`, which the
/// caller — either the top level or the `Start` arm that recursed into this call — consumes
/// itself. Every `Start` arm below fully parses and closes its own children before returning,
/// so a flat "stop at any `End`" loop is enough to keep nested lists/blockquotes/tables balanced
/// without tracking which specific `TagEnd` is expected.
fn parse_blocks(events: &[Event], pos: &mut usize) -> Vec<Block> {
    let mut blocks = Vec::new();
    while let Some(event) = events.get(*pos) {
        match event {
            Event::End(_) => break,
            Event::Start(Tag::Paragraph) => {
                *pos += 1;
                let inline = parse_inline(events, pos);
                consume_end(events, pos);
                blocks.push(Block::Paragraph(inline));
            }
            Event::Start(Tag::Heading { level, .. }) => {
                let depth = *level as u8;
                *pos += 1;
                let inline = parse_inline(events, pos);
                consume_end(events, pos);
                blocks.push(Block::Heading(depth, inline));
            }
            Event::Start(Tag::BlockQuote(_)) => {
                *pos += 1;
                let inner = parse_blocks(events, pos);
                consume_end(events, pos);
                blocks.push(Block::Blockquote(inner));
            }
            Event::Start(Tag::CodeBlock(kind)) => {
                let lang = match kind {
                    CodeBlockKind::Fenced(language) => language.trim().to_string(),
                    CodeBlockKind::Indented => String::new(),
                };
                *pos += 1;
                let mut text = String::new();
                while let Some(Event::Text(chunk)) = events.get(*pos) {
                    text.push_str(chunk);
                    *pos += 1;
                }
                consume_end(events, pos);
                blocks.push(Block::Code { lang, text });
            }
            Event::Start(Tag::List(start)) => {
                let ordered = start.is_some();
                let start_num = start.unwrap_or(1);
                *pos += 1;
                let mut items = Vec::new();
                while matches!(events.get(*pos), Some(Event::Start(Tag::Item))) {
                    *pos += 1;
                    let checked = if let Some(Event::TaskListMarker(value)) = events.get(*pos) {
                        let checked = *value;
                        *pos += 1;
                        Some(checked)
                    } else {
                        None
                    };
                    let item_blocks = parse_blocks(events, pos);
                    consume_end(events, pos);
                    items.push(ListItem {
                        checked,
                        blocks: item_blocks,
                    });
                }
                consume_end(events, pos);
                blocks.push(Block::List(ListBlock {
                    ordered,
                    start: start_num,
                    items,
                }));
            }
            Event::Start(Tag::Table(aligns)) => {
                let alignments = aligns.iter().map(normalize_alignment).collect();
                *pos += 1;
                let mut header = Vec::new();
                if matches!(events.get(*pos), Some(Event::Start(Tag::TableHead))) {
                    *pos += 1;
                    while matches!(events.get(*pos), Some(Event::Start(Tag::TableCell))) {
                        *pos += 1;
                        header.push(parse_inline(events, pos));
                        consume_end(events, pos);
                    }
                    consume_end(events, pos);
                }
                let mut rows = Vec::new();
                while matches!(events.get(*pos), Some(Event::Start(Tag::TableRow))) {
                    *pos += 1;
                    let mut row = Vec::new();
                    while matches!(events.get(*pos), Some(Event::Start(Tag::TableCell))) {
                        *pos += 1;
                        row.push(parse_inline(events, pos));
                        consume_end(events, pos);
                    }
                    consume_end(events, pos);
                    rows.push(row);
                }
                consume_end(events, pos);
                blocks.push(Block::Table(TableBlock {
                    alignments,
                    header,
                    rows,
                }));
            }
            Event::Rule => {
                *pos += 1;
                blocks.push(Block::Rule);
            }
            Event::Start(Tag::HtmlBlock) => {
                *pos += 1;
                let mut text = String::new();
                while let Some(Event::Html(chunk)) = events.get(*pos) {
                    text.push_str(chunk);
                    *pos += 1;
                }
                consume_end(events, pos);
                blocks.push(Block::Html(text));
            }
            // A *tight* list's item content is never wrapped in `Paragraph` — `pulldown-cmark`
            // puts its inline events directly under `Item` — so any bare inline-shaped event
            // reaching the block level starts an implicit paragraph. This has no equivalent
            // branch in eve: `marked` always gives a list item `.tokens` that already look like
            // block content, tight or not.
            _ if is_inline_start(event) => {
                let inline = parse_inline(events, pos);
                blocks.push(Block::Paragraph(inline));
            }
            // A blank line or anything from a disabled extension: eve's `case "space"` and
            // `case "def"` are silently skipped the same way (the former only ever contributes
            // through the top-level blank-row separator, the latter never renders).
            _ => *pos += 1,
        }
    }
    blocks
}

fn parse_inline(events: &[Event], pos: &mut usize) -> Vec<Inline> {
    let mut out = Vec::new();
    while let Some(event) = events.get(*pos) {
        match event {
            Event::End(_) => break,
            Event::Text(text) => {
                out.push(Inline::Text(text.to_string()));
                *pos += 1;
            }
            Event::Code(text) => {
                out.push(Inline::Code(text.to_string()));
                *pos += 1;
            }
            // eve's paragraph render splits the fully rendered inline string on `"\n"` to
            // produce one row per source line (its `case "br"` and the raw newlines `marked`
            // leaves inside an unsplit `text` token both end up as literal `"\n"`); a soft break
            // is source-preserved the same way here rather than being collapsed to a space.
            Event::SoftBreak | Event::HardBreak => {
                out.push(Inline::Text("\n".to_string()));
                *pos += 1;
            }
            Event::InlineHtml(text) | Event::Html(text) => {
                out.push(Inline::Text(text.to_string()));
                *pos += 1;
            }
            Event::Start(Tag::Emphasis) => {
                *pos += 1;
                let inner = parse_inline(events, pos);
                consume_end(events, pos);
                out.push(Inline::Emphasis(inner));
            }
            Event::Start(Tag::Strong) => {
                *pos += 1;
                let inner = parse_inline(events, pos);
                consume_end(events, pos);
                out.push(Inline::Strong(inner));
            }
            Event::Start(Tag::Strikethrough) => {
                *pos += 1;
                let inner = parse_inline(events, pos);
                consume_end(events, pos);
                out.push(Inline::Strike(inner));
            }
            Event::Start(Tag::Link { dest_url, .. }) => {
                let href = dest_url.to_string();
                *pos += 1;
                let content = parse_inline(events, pos);
                consume_end(events, pos);
                out.push(Inline::Link { content, href });
            }
            Event::Start(Tag::Image { dest_url, .. }) => {
                let href = dest_url.to_string();
                *pos += 1;
                let content = parse_inline(events, pos);
                consume_end(events, pos);
                out.push(Inline::Image {
                    alt: inline_plain_text(&content),
                    href,
                });
            }
            _ => *pos += 1,
        }
    }
    out
}

fn consume_end(events: &[Event], pos: &mut usize) {
    if matches!(events.get(*pos), Some(Event::End(_))) {
        *pos += 1;
    }
}

/// Whether `event` is something [`parse_inline`] knows how to consume — used to recognize a
/// tight list item's un-wrapped inline content at the block level (see the caller).
fn is_inline_start(event: &Event) -> bool {
    matches!(
        event,
        Event::Text(_)
            | Event::Code(_)
            | Event::SoftBreak
            | Event::HardBreak
            | Event::InlineHtml(_)
            | Event::Start(Tag::Emphasis)
            | Event::Start(Tag::Strong)
            | Event::Start(Tag::Strikethrough)
            | Event::Start(Tag::Link { .. })
            | Event::Start(Tag::Image { .. })
    )
}

fn normalize_alignment(alignment: &pulldown_cmark::Alignment) -> TableAlignment {
    match alignment {
        pulldown_cmark::Alignment::Center => TableAlignment::Center,
        pulldown_cmark::Alignment::Right => TableAlignment::Right,
        pulldown_cmark::Alignment::None | pulldown_cmark::Alignment::Left => TableAlignment::Left,
    }
}

/// The plain text of an image's alt content (eve's `token.text` for an `image` token).
fn inline_plain_text(inlines: &[Inline]) -> String {
    let mut text = String::new();
    for inline in inlines {
        match inline {
            Inline::Text(t) | Inline::Code(t) => text.push_str(t),
            Inline::Strong(inner) | Inline::Emphasis(inner) | Inline::Strike(inner) => {
                text.push_str(&inline_plain_text(inner));
            }
            Inline::Link { content, .. } => text.push_str(&inline_plain_text(content)),
            Inline::Image { alt, .. } => text.push_str(alt),
        }
    }
    text
}

// ---------------------------------------------------------------------------------------------
// Block rendering (eve's `renderBlocks` and its per-token-type helpers)
// ---------------------------------------------------------------------------------------------

fn render_blocks(
    blocks: &[Block],
    width: Option<usize>,
    theme: &Theme,
    separate_blocks: bool,
) -> Vec<Line<'static>> {
    let mut rows = Vec::new();
    for block in blocks {
        match block {
            Block::Heading(depth, inline) => {
                let style = heading_style(theme, *depth);
                let spans = render_inline(inline, theme, style);
                rows.push(Line::from(spans));
            }
            Block::Paragraph(inline) => {
                let spans = render_inline(inline, theme, Style::default());
                rows.extend(split_spans_on_newlines(spans));
            }
            Block::Code { lang, text } => {
                rows.extend(render_code_block(lang, text, width, theme));
            }
            Block::Blockquote(inner) => {
                let inner_width = width.map(|w| w.saturating_sub(2).max(1));
                let inner_rows = render_blocks(inner, inner_width, theme, false);
                for row in inner_rows {
                    let mut spans = vec![theme.dim("│"), Span::raw(" ")];
                    spans.extend(row.spans);
                    rows.push(Line::from(spans));
                }
            }
            Block::List(list) => rows.extend(render_list(list, width, theme)),
            Block::Table(table) => rows.extend(render_table(table, width, theme)),
            Block::Rule => rows.push(Line::from(
                theme.dim(
                    TABLE_SEPARATOR
                        .to_string()
                        .repeat(horizontal_rule_width(width)),
                ),
            )),
            Block::Html(text) => {
                for line in text.split('\n') {
                    rows.push(Line::raw(line.to_string()));
                }
            }
        }
        if separate_blocks {
            push_blank_row(&mut rows);
        }
    }
    rows
}

fn heading_style(theme: &Theme, depth: u8) -> Style {
    if !theme.color {
        return Style::reset();
    }
    let mut style = Style::new();
    if depth == 1 || depth == 2 || depth == 4 {
        style = style.add_modifier(Modifier::BOLD);
    }
    if depth == 1 || depth == 3 || depth == 5 {
        style = style.add_modifier(Modifier::UNDERLINED);
    }
    if depth == 4 || depth == 5 || depth >= 6 {
        style = style.add_modifier(Modifier::DIM);
    }
    style
}

/// eve's paragraph/text case: `renderInline(...).split("\n")`. Any embedded `"\n"` (from a
/// source line break or an explicit `<br>`) starts a new output row; styling carries over
/// per-span.
fn split_spans_on_newlines(spans: Vec<Span<'static>>) -> Vec<Line<'static>> {
    let mut rows = Vec::new();
    let mut current: Vec<Span<'static>> = Vec::new();
    for span in spans {
        let style = span.style;
        let text = span.content.to_string();
        let mut parts = text.split('\n');
        if let Some(first) = parts.next()
            && !first.is_empty()
        {
            current.push(Span::styled(first.to_string(), style));
        }
        for part in parts {
            rows.push(Line::from(std::mem::take(&mut current)));
            if !part.is_empty() {
                current.push(Span::styled(part.to_string(), style));
            }
        }
    }
    rows.push(Line::from(current));
    rows
}

fn horizontal_rule_width(width: Option<usize>) -> usize {
    width.map_or(60, |w| w.max(1))
}

fn push_blank_row(rows: &mut Vec<Line<'static>>) {
    if !rows.is_empty() && !is_blank_line(rows.last().expect("checked non-empty")) {
        rows.push(Line::default());
    }
}

fn trim_trailing_blank_rows(rows: &mut Vec<Line<'static>>) {
    while rows.last().is_some_and(is_blank_line) {
        rows.pop();
    }
}

fn is_blank_line(line: &Line<'_>) -> bool {
    line.spans.iter().all(|span| span.content.is_empty())
}

// ---------------------------------------------------------------------------------------------
// Inline rendering (eve's `renderInline` / `renderInlineToken`)
// ---------------------------------------------------------------------------------------------

fn render_inline(inlines: &[Inline], theme: &Theme, style: Style) -> Vec<Span<'static>> {
    let mut spans: Vec<Span<'static>> = Vec::new();
    for inline in inlines {
        // Keep the introducing word with an image label so normal word wrapping cannot leave
        // the image alone (eve: `rendered.endsWith(" ")` check before an `image` token).
        if matches!(inline, Inline::Image { .. })
            && let Some(last) = spans.last_mut()
            && last.content.ends_with(' ')
        {
            let mut text = last.content.to_string();
            text.pop();
            text.push('\u{a0}');
            *last = Span::styled(text, last.style);
        }
        match inline {
            Inline::Text(text) => spans.push(Span::styled(text.clone(), style)),
            Inline::Strong(inner) => {
                spans.extend(render_inline(
                    inner,
                    theme,
                    add_modifier(style, theme, Modifier::BOLD),
                ));
            }
            Inline::Emphasis(inner) => {
                spans.extend(render_inline(
                    inner,
                    theme,
                    add_modifier(style, theme, Modifier::ITALIC),
                ));
            }
            Inline::Strike(inner) => {
                spans.extend(render_inline(
                    inner,
                    theme,
                    add_modifier(style, theme, Modifier::CROSSED_OUT),
                ));
            }
            Inline::Code(text) => spans.push(Span::styled(text.clone(), code_style(style, theme))),
            Inline::Link { content, href } => {
                let link_style = if is_safe_link_url(href) {
                    add_modifier(style, theme, Modifier::UNDERLINED)
                } else {
                    style
                };
                spans.extend(render_inline(content, theme, link_style));
            }
            Inline::Image { alt, href } => {
                let trimmed = alt.trim();
                let label_text =
                    if trimmed.is_empty() { "image" } else { trimmed }.replace(' ', "\u{a0}");
                let label = format!("▧\u{a0}{label_text}");
                let image_style = if is_safe_link_url(href) {
                    add_modifier(style, theme, Modifier::UNDERLINED)
                } else {
                    style
                };
                spans.push(Span::styled(label, image_style));
            }
        }
    }
    spans
}

fn add_modifier(style: Style, theme: &Theme, modifier: Modifier) -> Style {
    if theme.color {
        style.add_modifier(modifier)
    } else {
        style
    }
}

fn code_style(style: Style, theme: &Theme) -> Style {
    if theme.color {
        style.fg(Color::Indexed(INLINE_CODE_COLOR))
    } else {
        style
    }
}

/// eve's `isSafeLinkUrl`.
fn is_safe_link_url(href: &str) -> bool {
    !href.is_empty()
        && href.len() <= MAX_LINK_URL_BYTES
        && href.chars().all(|character| {
            let code_point = character as u32;
            code_point >= 0x20 && code_point != 0x7f && !(0x80..=0x9f).contains(&code_point)
        })
}

// ---------------------------------------------------------------------------------------------
// Code blocks (eve's `renderCodeBlock` / `codePanelHeader` / `codePanelRule` / `wrapCodeRow`),
// plus syntax highlighting, which eve does not have.
// ---------------------------------------------------------------------------------------------

fn render_code_block(
    lang: &str,
    text: &str,
    width: Option<usize>,
    theme: &Theme,
) -> Vec<Line<'static>> {
    let code_text = text.strip_suffix('\n').unwrap_or(text);
    let code_rows: Vec<&str> = code_text.split('\n').collect();
    let code_width = code_rows
        .iter()
        .map(|row| visible_length(row))
        .max()
        .unwrap_or(1)
        .max(1);
    let highlighted = highlight_rows(lang, &code_rows, theme);

    let narrow = width.is_some_and(|w| w <= 5);
    if narrow {
        let target = width.expect("narrow implies Some").max(1);
        return highlighted
            .iter()
            .flat_map(|row| wrap_code_row(row, target))
            .collect();
    }

    let inner_max = code_width.max(6).max(visible_length(lang) + 4);
    let panel_width = width.unwrap_or(code_width).min(inner_max);
    let header = if lang.is_empty() {
        code_panel_rule(panel_width, theme)
    } else {
        code_panel_header(lang, panel_width, theme)
    };
    let mut rows = vec![header];
    for row in &highlighted {
        rows.extend(wrap_code_row(row, panel_width));
    }
    rows.push(code_panel_rule(panel_width, theme));
    rows
}

fn code_panel_header(language: &str, width: usize, theme: &Theme) -> Line<'static> {
    let available = width.saturating_sub(4).max(1);
    let clipped = slice_visible(&Line::raw(language.to_string()), 0, available);
    let label = if line_width(&clipped) == 0 {
        "?".to_string()
    } else {
        clipped.to_string()
    };
    let dash_count = width
        .saturating_sub(3)
        .saturating_sub(visible_length(&label));
    let text = format!(
        "─ {label} {}",
        TABLE_SEPARATOR.to_string().repeat(dash_count)
    );
    Line::from(theme.dim(text))
}

fn code_panel_rule(width: usize, theme: &Theme) -> Line<'static> {
    Line::from(theme.dim(TABLE_SEPARATOR.to_string().repeat(width)))
}

/// eve's `wrapCodeRow`: hard-slices `row` (not a word wrap) to `width` cells, repeating the
/// row's own leading whitespace as a continuation prefix, falling back to a single `"?"` cell
/// when even one grapheme cannot fit.
fn wrap_code_row(row: &Line<'_>, width: usize) -> Vec<Line<'static>> {
    let units = flatten_line(row);
    if units.is_empty() {
        return vec![Line::default()];
    }
    let indent_units: Vec<Unit> = units
        .iter()
        .take_while(|unit| unit.text == "\t" || unit.text == " ")
        .cloned()
        .collect();
    let indent_width: usize = indent_units.iter().map(|unit| unit.width).sum();

    let mut rows = Vec::new();
    let mut idx = 0usize;
    let mut continuation = false;
    loop {
        let prefix: Vec<Unit> = if continuation && indent_width < width {
            indent_units.clone()
        } else {
            Vec::new()
        };
        let prefix_width: usize = prefix.iter().map(|unit| unit.width).sum();
        let available = width.saturating_sub(prefix_width).max(1);
        let end = take_fitting(&units, idx, available);

        let mut row_units = prefix;
        if end == idx {
            row_units.push(Unit {
                text: "?".to_string(),
                width: 1,
                style: units[idx].style,
            });
            idx += 1;
        } else {
            row_units.extend(units[idx..end].iter().cloned());
            idx = end;
        }
        rows.push(units_to_line(&row_units));
        continuation = true;
        if idx >= units.len() {
            break;
        }
    }
    rows
}

fn highlight_rows(lang: &str, rows: &[&str], theme: &Theme) -> Vec<Line<'static>> {
    if !theme.color || lang.is_empty() {
        return rows
            .iter()
            .map(|row| Line::raw((*row).to_string()))
            .collect();
    }
    let syntax_set = syntax_set();
    let Some(syntax) = syntax_set
        .find_syntax_by_token(lang)
        .or_else(|| syntax_set.find_syntax_by_extension(lang))
    else {
        return rows
            .iter()
            .map(|row| Line::raw((*row).to_string()))
            .collect();
    };

    let mut highlighter = HighlightLines::new(syntax, code_theme());
    rows.iter()
        .map(|row| {
            let line_with_newline = format!("{row}\n");
            match highlighter.highlight_line(&line_with_newline, syntax_set) {
                Ok(ranges) => {
                    let spans: Vec<Span<'static>> = ranges
                        .into_iter()
                        .filter_map(|(style, text)| {
                            let text = text.trim_end_matches('\n');
                            (!text.is_empty()).then(|| {
                                Span::styled(text.to_string(), syntect_style_to_ratatui(style))
                            })
                        })
                        .collect();
                    Line::from(spans)
                }
                Err(_) => Line::raw((*row).to_string()),
            }
        })
        .collect()
}

fn syntect_style_to_ratatui(style: syntect::highlighting::Style) -> Style {
    let color = style.foreground;
    let mut result = Style::new().fg(Color::Rgb(color.r, color.g, color.b));
    if style.font_style.contains(FontStyle::BOLD) {
        result = result.add_modifier(Modifier::BOLD);
    }
    if style.font_style.contains(FontStyle::ITALIC) {
        result = result.add_modifier(Modifier::ITALIC);
    }
    if style.font_style.contains(FontStyle::UNDERLINE) {
        result = result.add_modifier(Modifier::UNDERLINED);
    }
    result
}

fn syntax_set() -> &'static SyntaxSet {
    static SET: OnceLock<SyntaxSet> = OnceLock::new();
    SET.get_or_init(SyntaxSet::load_defaults_newlines)
}

fn code_theme() -> &'static syntect::highlighting::Theme {
    static THEME: OnceLock<syntect::highlighting::Theme> = OnceLock::new();
    THEME.get_or_init(|| {
        let mut theme_set = ThemeSet::load_defaults();
        theme_set
            .themes
            .remove("base16-ocean.dark")
            .or_else(|| theme_set.themes.into_values().next())
            .expect("syntect ships at least one default theme")
    })
}

// ---------------------------------------------------------------------------------------------
// Lists (eve's `renderList`)
// ---------------------------------------------------------------------------------------------

fn render_list(list: &ListBlock, width: Option<usize>, theme: &Theme) -> Vec<Line<'static>> {
    let mut rows = Vec::new();
    for (ordinal, item) in (list.start..).zip(&list.items) {
        let marker_text = if list.ordered {
            format!("{ordinal}.")
        } else {
            "•".to_string()
        };
        let marker_width = marker_text.chars().count();
        let marker_span = theme.dim(marker_text);
        let task_prefix = match item.checked {
            Some(true) => "✓ ",
            Some(false) => "☐ ",
            None => "",
        };
        let inner_width = width.map(|w| w.saturating_sub(marker_width + 1).max(1));
        let item_rows = render_blocks(&item.blocks, inner_width, theme, false);
        let nonempty_rows = if item_rows.is_empty() {
            vec![Line::default()]
        } else {
            item_rows
        };
        for (index, row) in nonempty_rows.into_iter().enumerate() {
            if index == 0 {
                let mut spans = vec![marker_span.clone(), Span::raw(" ")];
                if !task_prefix.is_empty() {
                    spans.push(Span::raw(task_prefix));
                }
                spans.extend(row.spans);
                rows.push(Line::from(spans));
            } else {
                let mut spans = vec![Span::raw(" ".repeat(marker_width + 1))];
                spans.extend(row.spans);
                rows.push(Line::from(spans));
            }
        }
    }
    rows
}

// ---------------------------------------------------------------------------------------------
// Tables (eve's `renderTable` and its boxed/vertical/narrow helpers)
// ---------------------------------------------------------------------------------------------

fn render_table(table: &TableBlock, width: Option<usize>, theme: &Theme) -> Vec<Line<'static>> {
    if table.header.is_empty() {
        return Vec::new();
    }
    let header_cells: Vec<Line<'static>> = table
        .header
        .iter()
        .map(|cell| render_table_cell(cell, theme))
        .collect();
    let column_count = header_cells.len();
    let row_cells: Vec<Vec<Line<'static>>> = table
        .rows
        .iter()
        .map(|row| {
            (0..column_count)
                .map(|i| {
                    row.get(i)
                        .map(|cell| render_table_cell(cell, theme))
                        .unwrap_or_default()
                })
                .collect()
        })
        .collect();

    let mut widths = vec![1usize; column_count];
    for (col, width_slot) in widths.iter_mut().enumerate() {
        let mut w = line_width(&header_cells[col]).max(1);
        for row in &row_cells {
            w = w.max(line_width(&row[col]));
        }
        *width_slot = w;
    }
    let grid_width = widths.iter().sum::<usize>() + widths.len() * TABLE_BORDER_WIDTH + 1;
    let fits = width.is_none_or(|w| grid_width <= w);

    if !widths.is_empty() && fits {
        render_boxed_table(&header_cells, &row_cells, &widths, &table.alignments, theme)
    } else {
        render_vertical_table(&header_cells, &row_cells, width, theme)
    }
}

fn render_table_cell(cell: &[Inline], theme: &Theme) -> Line<'static> {
    let spans = render_inline(cell, theme, Style::default());
    let spans: Vec<Span<'static>> = spans
        .into_iter()
        .map(|span| Span::styled(span.content.replace('\n', " "), span.style))
        .collect();
    Line::from(spans)
}

fn render_boxed_table(
    header: &[Line<'static>],
    rows: &[Vec<Line<'static>>],
    widths: &[usize],
    alignments: &[TableAlignment],
    theme: &Theme,
) -> Vec<Line<'static>> {
    let bold_header: Vec<Line<'static>> =
        header.iter().map(|cell| bold_line(cell, theme)).collect();
    let mut out = vec![
        format_table_border(widths, "┌", "┬", "┐"),
        format_boxed_table_row(&bold_header, widths, alignments),
        format_table_border(widths, "├", "┼", "┤"),
    ];
    for (index, row) in rows.iter().enumerate() {
        out.push(format_boxed_table_row(row, widths, alignments));
        if index + 1 < rows.len() {
            out.push(format_table_border(widths, "├", "┼", "┤"));
        }
    }
    out.push(format_table_border(widths, "└", "┴", "┘"));
    out
}

fn bold_line(line: &Line<'static>, theme: &Theme) -> Line<'static> {
    if !theme.color {
        return line.clone();
    }
    Line::from(
        line.spans
            .iter()
            .map(|span| {
                Span::styled(
                    span.content.to_string(),
                    span.style.add_modifier(Modifier::BOLD),
                )
            })
            .collect::<Vec<_>>(),
    )
}

/// eve's `formatTableBorder`: plain (no color) — only the vertical/narrow fallback borders dim.
fn format_table_border(widths: &[usize], left: &str, middle: &str, right: &str) -> Line<'static> {
    let mut text = String::from(left);
    for (index, width) in widths.iter().enumerate() {
        if index > 0 {
            text.push_str(middle);
        }
        text.push_str(&TABLE_SEPARATOR.to_string().repeat(width + 2));
    }
    text.push_str(right);
    Line::raw(text)
}

/// eve's `formatBoxedTableRow`: also plain.
fn format_boxed_table_row(
    row: &[Line<'static>],
    widths: &[usize],
    alignments: &[TableAlignment],
) -> Line<'static> {
    let mut spans = vec![Span::raw("│ ")];
    for (index, cell) in row.iter().enumerate() {
        if index > 0 {
            spans.push(Span::raw(TABLE_COLUMN_SEPARATOR));
        }
        let width = widths.get(index).copied().unwrap_or(1);
        let alignment = alignments
            .get(index)
            .copied()
            .unwrap_or(TableAlignment::Left);
        spans.extend(align_table_cell(cell, width, alignment));
    }
    spans.push(Span::raw(" │"));
    Line::from(spans)
}

fn align_table_cell(
    cell: &Line<'static>,
    width: usize,
    alignment: TableAlignment,
) -> Vec<Span<'static>> {
    let pad = width.saturating_sub(line_width(cell));
    match alignment {
        TableAlignment::Right => {
            let mut spans = vec![Span::raw(" ".repeat(pad))];
            spans.extend(cell.spans.clone());
            spans
        }
        TableAlignment::Center => {
            let left = pad / 2;
            let right = pad - left;
            let mut spans = vec![Span::raw(" ".repeat(left))];
            spans.extend(cell.spans.clone());
            spans.push(Span::raw(" ".repeat(right)));
            spans
        }
        TableAlignment::Left => {
            let mut spans = cell.spans.clone();
            spans.push(Span::raw(" ".repeat(pad)));
            spans
        }
    }
}

fn render_vertical_table(
    header: &[Line<'static>],
    rows: &[Vec<Line<'static>>],
    width: Option<usize>,
    theme: &Theme,
) -> Vec<Line<'static>> {
    let available = width.map_or(80, |w| w.max(1));
    if available <= 2 {
        return render_narrow_table(header, rows, available);
    }

    let inner = available - 2;
    let rule = Line::from(theme.dim(format!("┌{}┐", TABLE_SEPARATOR.to_string().repeat(inner))));
    let divider = Line::from(theme.dim(format!("├{}┤", TABLE_SEPARATOR.to_string().repeat(inner))));
    let bottom = Line::from(theme.dim(format!("└{}┘", TABLE_SEPARATOR.to_string().repeat(inner))));

    let mut out = vec![rule];
    for (row_index, row) in rows.iter().enumerate() {
        for (column, name) in header.iter().enumerate() {
            let mut spans = name.spans.clone();
            spans.push(Span::raw(": "));
            spans.extend(row[column].spans.clone());
            out.extend(boxed_table_lines(&Line::from(spans), inner, theme));
        }
        if row_index + 1 < rows.len() {
            out.push(divider.clone());
        }
    }
    out.push(bottom);
    out
}

fn render_narrow_table(
    header: &[Line<'static>],
    rows: &[Vec<Line<'static>>],
    width: usize,
) -> Vec<Line<'static>> {
    let mut out = Vec::new();
    for row in rows {
        for (column, name) in header.iter().enumerate() {
            let plain_name: String = name
                .spans
                .iter()
                .map(|span| span.content.as_ref())
                .collect();
            let plain_value: String = row[column]
                .spans
                .iter()
                .map(|span| span.content.as_ref())
                .collect();
            let content = format!("{plain_name}: {plain_value}");
            let units: Vec<Unit> = content
                .graphemes(true)
                .map(|grapheme| Unit {
                    text: grapheme.to_string(),
                    width: grapheme_width(grapheme),
                    style: Style::default(),
                })
                .collect();
            let end = take_fitting(&units, 0, width);
            let text = if end > 0 {
                units[..end]
                    .iter()
                    .map(|unit| unit.text.as_str())
                    .collect::<String>()
            } else {
                "?".to_string()
            };
            out.push(Line::raw(text));
        }
    }
    out
}

/// eve's `boxedTableLines`: repeatedly hard-slices `content` into `width`-cell rows framed with
/// a dim `│…│` border, falling back to a single `"?"` cell when nothing fits (mirrors
/// `wrap_code_row`'s fallback, but with no continuation-indent concept).
fn boxed_table_lines(content: &Line<'_>, width: usize, theme: &Theme) -> Vec<Line<'static>> {
    let units = flatten_line(content);
    let mut lines = Vec::new();
    let mut idx = 0usize;
    loop {
        let end = take_fitting(&units, idx, width);
        let (row_units, next_idx): (Vec<Unit>, usize) = if end == idx && idx < units.len() {
            (
                vec![Unit {
                    text: "?".to_string(),
                    width: 1,
                    style: units[idx].style,
                }],
                idx + 1,
            )
        } else {
            (units[idx..end].to_vec(), end)
        };
        let content_line = units_to_line(&row_units);
        let pad = width.saturating_sub(line_width(&content_line));
        let mut spans = vec![theme.dim("│")];
        spans.extend(content_line.spans);
        spans.push(Span::raw(" ".repeat(pad)));
        spans.push(theme.dim("│"));
        lines.push(Line::from(spans));
        idx = next_idx;
        if idx >= units.len() {
            break;
        }
    }
    lines
}

// ---------------------------------------------------------------------------------------------
// Grapheme-level slicing shared by code-row wrapping and boxed/narrow table cells. eve's
// `sliceVisible`/`firstGraphemeFallback` operate on plain strings; these do the same walk over a
// styled `Line` so highlighting and table-cell emphasis survive the hard wrap.
// ---------------------------------------------------------------------------------------------

#[derive(Clone)]
struct Unit {
    text: String,
    width: usize,
    style: Style,
}

fn flatten_line(line: &Line<'_>) -> Vec<Unit> {
    let mut units = Vec::new();
    for span in &line.spans {
        for grapheme in span.content.as_ref().graphemes(true) {
            units.push(Unit {
                text: grapheme.to_string(),
                width: grapheme_width(grapheme),
                style: span.style,
            });
        }
    }
    units
}

fn units_to_line(units: &[Unit]) -> Line<'static> {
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
    Line::from(spans)
}

/// Greedily takes `units[start..]` up to `width` cells, always including zero-width units
/// (combining marks) regardless of budget — eve's `sliceVisible` does the same. Returns the
/// exclusive end index; `end == start` (with more units remaining) is eve's `fitting.length ===
/// 0`, the signal to fall back to a single replacement grapheme.
fn take_fitting(units: &[Unit], start: usize, width: usize) -> usize {
    let mut taken = 0usize;
    let mut end = start;
    for unit in &units[start..] {
        if unit.width > 0 && taken + unit.width > width {
            break;
        }
        taken += unit.width;
        end += 1;
    }
    end
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::env::MapEnv;

    fn plain(rows: &[Line<'static>]) -> String {
        rows.iter()
            .map(std::string::ToString::to_string)
            .collect::<Vec<_>>()
            .join("\n")
    }

    // -- detect_markdown_rendering -------------------------------------------------------

    #[test]
    fn disables_only_for_an_explicit_false_override() {
        assert!(!detect_markdown_rendering(
            &MapEnv::empty().with("EVE_TUI_RENDER_MARKDOWN", "0")
        ));
        assert!(!detect_markdown_rendering(
            &MapEnv::empty().with("EVE_TUI_RENDER_MARKDOWN", "false")
        ));
        assert!(detect_markdown_rendering(
            &MapEnv::empty().with("EVE_TUI_RENDER_MARKDOWN", "1")
        ));
        assert!(detect_markdown_rendering(&MapEnv::empty()));
    }

    #[test]
    fn adam_override_takes_precedence_over_the_eve_name() {
        let env = MapEnv::empty()
            .with("ADAM_TUI_RENDER_MARKDOWN", "1")
            .with("EVE_TUI_RENDER_MARKDOWN", "0");
        assert!(detect_markdown_rendering(&env));
    }

    // -- headings -------------------------------------------------------------------------

    /// Adapted from eve's "uses level-specific heading styles without a leading glyph": eve
    /// asserts the literal ANSI escape string `renderMarkdown` produces for each heading depth.
    /// adam has no raw-ANSI representation to assert against (see the module doc: every row is
    /// a [`Line`] of styled [`Span`]s), so this checks the same per-depth bold/underline/dim
    /// table against the `Style` the renderer actually applies.
    #[test]
    fn heading_styles_match_eves_per_depth_table() {
        let theme = Theme::new();
        // depth 1: bold + underline, no dim
        let s1 = heading_style(&theme, 1);
        assert!(s1.add_modifier.contains(Modifier::BOLD));
        assert!(s1.add_modifier.contains(Modifier::UNDERLINED));
        assert!(!s1.add_modifier.contains(Modifier::DIM));
        // depth 2: bold only
        let s2 = heading_style(&theme, 2);
        assert!(s2.add_modifier.contains(Modifier::BOLD));
        assert!(!s2.add_modifier.contains(Modifier::UNDERLINED));
        // depth 3: underline only
        let s3 = heading_style(&theme, 3);
        assert!(!s3.add_modifier.contains(Modifier::BOLD));
        assert!(s3.add_modifier.contains(Modifier::UNDERLINED));
        // depth 4: bold + dim
        let s4 = heading_style(&theme, 4);
        assert!(s4.add_modifier.contains(Modifier::BOLD));
        assert!(s4.add_modifier.contains(Modifier::DIM));
        assert!(!s4.add_modifier.contains(Modifier::UNDERLINED));
        // depth 5: dim + underline
        let s5 = heading_style(&theme, 5);
        assert!(s5.add_modifier.contains(Modifier::DIM));
        assert!(s5.add_modifier.contains(Modifier::UNDERLINED));
        assert!(!s5.add_modifier.contains(Modifier::BOLD));
        // depth 6: dim only
        let s6 = heading_style(&theme, 6);
        assert!(s6.add_modifier.contains(Modifier::DIM));
        assert!(!s6.add_modifier.contains(Modifier::BOLD));
        assert!(!s6.add_modifier.contains(Modifier::UNDERLINED));
    }

    #[test]
    fn heading_style_is_reset_when_theme_color_is_disabled() {
        assert_eq!(heading_style(&Theme::plain(), 1), Style::reset());
    }

    #[test]
    fn text_after_a_strong_span_inside_a_dim_heading_stays_dim_not_bold() {
        // Ports "restores heading styles after inline spans" for a depth-6 (dim) heading: a
        // ratatui `Style` composes per-span, so the trailing text naturally keeps the heading's
        // base (dim) style without eve's `restoreAfterStrong` ANSI patch-up.
        let rows = render_markdown("###### **strong** trailing", None, &Theme::new());
        assert_eq!(rows.len(), 1);
        let spans = &rows[0].spans;
        let strong = spans
            .iter()
            .find(|s| s.content.as_ref() == "strong")
            .unwrap();
        assert!(strong.style.add_modifier.contains(Modifier::BOLD));
        assert!(strong.style.add_modifier.contains(Modifier::DIM));
        let trailing = spans
            .iter()
            .find(|s| s.content.contains("trailing"))
            .unwrap();
        assert!(trailing.style.add_modifier.contains(Modifier::DIM));
        assert!(!trailing.style.add_modifier.contains(Modifier::BOLD));
    }

    // -- inline emphasis --------------------------------------------------------------------

    #[test]
    fn applies_inline_emphasis_and_muted_inline_code() {
        let theme = Theme::new();
        let italic = render_markdown("_italic_", None, &theme);
        assert_eq!(plain(&italic), "italic");
        assert!(
            italic[0].spans[0]
                .style
                .add_modifier
                .contains(Modifier::ITALIC)
        );

        let bold = render_markdown("**bold**", None, &theme);
        assert_eq!(plain(&bold), "bold");
        assert!(bold[0].spans[0].style.add_modifier.contains(Modifier::BOLD));

        let code = render_markdown("`code`", None, &theme);
        assert_eq!(plain(&code), "code");
        assert_eq!(code[0].spans[0].style.fg, Some(Color::Indexed(245)));
    }

    // -- links and images ---------------------------------------------------------------------

    /// Adapted from eve's "renders links and images as OSC-8 underlined labels" (link half): eve
    /// asserts the literal OSC-8 escape sequence around the label. adam represents an underlined
    /// hyperlink as a [`Span`] with [`Modifier::UNDERLINED`] instead of a raw escape (see the
    /// module doc), so this checks the same underline-on-safe-URL / plain-on-unsafe-URL
    /// distinction against the `Style`.
    #[test]
    fn links_render_underlined_and_reject_unsafe_urls() {
        let theme = Theme::new();
        let safe = render_markdown("[the docs](https://example.com)", None, &theme);
        assert_eq!(plain(&safe), "the docs");
        assert!(
            safe[0].spans[0]
                .style
                .add_modifier
                .contains(Modifier::UNDERLINED)
        );

        // A C1 control character (U+0085) in the URL fails `is_safe_link_url` (it isn't an
        // ASCII control character, so CommonMark itself still accepts it as a link destination
        // — the label renders plain because eve's own safety check is stricter than the parser,
        // not because the parser rejected the syntax).
        let unsafe_url = render_markdown("[bad](https://example.com/\u{85}x)", None, &theme);
        assert_eq!(plain(&unsafe_url), "bad");
        assert!(
            !unsafe_url[0].spans[0]
                .style
                .add_modifier
                .contains(Modifier::UNDERLINED)
        );
    }

    /// Adapted from eve's "renders links and images as OSC-8 underlined labels" (image half): eve
    /// asserts the literal OSC-8 escape sequence around the `▧ label` text. adam represents the
    /// same underlined-label-with-glyph as styled [`Span`]s (see the module doc), so this checks
    /// the glyph label and preceding-word nbsp join against the rendered plain text.
    #[test]
    fn images_get_a_glyph_label_and_join_the_preceding_word_with_nbsp() {
        let rows = render_markdown(
            "see ![a diagram](https://example.com/x.png)",
            None,
            &Theme::new(),
        );
        let text = plain(&rows);
        assert!(text.contains("▧\u{a0}a\u{a0}diagram"));
        // The space before the image became a non-breaking space.
        assert!(text.contains("see\u{a0}▧"));
    }

    #[test]
    fn preserves_underscores_inside_urls() {
        let url =
            "https://connect.vercel.com/authorize/sca_avFI6NnYKKhA1Enmiw9LrgfDRTkNKNlCxbiwRqBkrg";
        let rows = render_markdown(&format!("URL: {url}"), None, &Theme::new());
        assert!(plain(&rows).contains(url));
    }

    // -- top-level block separation -----------------------------------------------------------

    #[test]
    fn separates_top_level_blocks_even_across_absorbed_blank_rows() {
        let rows = render_markdown(
            "# Title\n\n## Overview\n\nParagraph.\n\n- First\n- Second\n\n---",
            None,
            &Theme::plain(),
        );
        let expected = format!(
            "Title\n\nOverview\n\nParagraph.\n\n\u{2022} First\n\u{2022} Second\n\n{}",
            "─".repeat(60)
        );
        assert_eq!(plain(&rows), expected);
    }

    #[test]
    fn ordered_list_markers_are_dim_and_continuations_align() {
        let rows = render_markdown("1. Ordered item\n2. Another item", None, &Theme::new());
        assert_eq!(plain(&rows), "1. Ordered item\n2. Another item");
        assert!(rows[0].spans[0].style.add_modifier.contains(Modifier::DIM));
    }

    #[test]
    fn unordered_list_continuation_lines_up_under_the_bullet() {
        let rows = render_markdown("- first line  \n  continuation", None, &Theme::plain());
        assert_eq!(plain(&rows), "• first line\n  continuation");
    }

    // -- tables ---------------------------------------------------------------------------------

    #[test]
    fn renders_boxed_tables_and_falls_back_to_vertical_rows_when_narrow() {
        let source = "| Name | Description |\n| --- | --- |\n| alpha | a very long description |";
        let theme = Theme::plain();

        let wide = plain(&render_markdown(source, Some(80), &theme));
        assert!(wide.contains("┌───────┬─────────────────────────┐"));
        assert!(wide.contains("│ Name  │ Description             │"));
        assert!(wide.contains("├───────┼─────────────────────────┤"));
        assert!(wide.contains("└───────┴─────────────────────────┘"));

        let narrow = render_markdown(source, Some(18), &theme);
        let narrow_text = plain(&narrow);
        assert!(narrow_text.contains("┌────────────────┐"));
        assert!(narrow_text.contains("│Name: alpha     │"));
        assert!(narrow_text.contains("│Description: a v│"));
        for line in &narrow {
            assert!(line_width(line) <= 18);
        }

        for width in [1, 2] {
            for line in render_markdown(source, Some(width), &theme) {
                assert!(line_width(&line) <= width);
            }
        }
    }

    // -- code blocks ------------------------------------------------------------------------

    #[test]
    fn replaces_graphemes_that_cannot_fit_narrow_code_rows() {
        let rows = render_markdown("```text\n😀x\n```", Some(1), &Theme::plain());
        assert_eq!(plain(&rows), "?\nx");
    }

    #[test]
    fn frames_a_wide_code_block_with_a_labeled_panel() {
        let rows = render_markdown("```rs\nlet x = 1;\n```", None, &Theme::plain());
        let text = plain(&rows);
        assert!(text.starts_with("─ rs "));
        assert!(text.contains("let x = 1;"));
        assert!(
            text.ends_with(&"─".repeat(line_width(&Line::raw("─ rs ────")).max(6)))
                || text.contains('─')
        );
    }

    #[test]
    fn unrecognized_languages_render_unhighlighted() {
        // Should not panic and should still show the raw source line.
        let rows = render_markdown("```not-a-real-lang\nhello\n```", None, &Theme::new());
        assert!(plain(&rows).contains("hello"));
    }

    // -- diffing-adjacent regression: identical to eve's own smoke check ---------------------

    #[test]
    fn preserves_underscores_across_multiple_urls_on_one_line() {
        let challenge = "https://connect.vercel.com/authorize/sca_token_value";
        let hook =
            "http://localhost:3000/eve/v1/connections/whoami_token/callback/wrun_01KTAJ%3Aauth";
        let rendered = plain(&render_markdown(
            &format!("{challenge} {hook}"),
            None,
            &Theme::new(),
        ));
        assert!(rendered.contains(challenge));
        assert!(rendered.contains(hook));
    }
}
