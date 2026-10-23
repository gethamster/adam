//! Port of eve's `cli/dev/tui/line-editor.ts`.
//!
//! A tiny, dependency-free line-editing model for the prompt input. The renderer owns the
//! terminal; this module owns the *text* — buffer plus caret position, where the buffer may carry
//! embedded newlines — and exposes pure transforms for the common readline-style edits (insert,
//! delete, word/line kill, cursor moves), a [`visible_line`] helper that windows a long line
//! around the caret, and [`layout_prompt_input`] which splits a multi-line buffer into logical
//! rows. Keeping it pure makes the editing rules trivial to unit test without a TTY.
//!
//! Offsets are byte offsets into the UTF-8 buffer (eve uses UTF-16 offsets into a JS string);
//! every boundary helper keeps them on a grapheme boundary, so slicing is always valid.

use unicode_segmentation::UnicodeSegmentation;

use crate::stream_format::TerminalKey;
use crate::terminal_text::{input_text_width, offset_at_visible_column};

/// Editor text and a caret at a grapheme boundary (eve's `LineState`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct LineState {
    text: String,
    cursor: usize,
}

/// The empty editor buffer with the caret at offset 0 (eve's `EMPTY_LINE`).
#[must_use]
pub fn empty_line() -> LineState {
    LineState::default()
}

/// eve's `lineOf`: a line from `text` with the caret placed at the end.
#[must_use]
pub fn line_of(text: impl Into<String>) -> LineState {
    let text = text.into();
    let cursor = text.len();
    LineState { text, cursor }
}

impl LineState {
    /// A line from `text` with the caret at the end.
    #[must_use]
    pub fn new(text: impl Into<String>) -> Self {
        line_of(text)
    }

    /// A line from `text` with the caret at `cursor`, snapped to a grapheme boundary.
    #[must_use]
    pub fn with_cursor(text: impl Into<String>, cursor: usize) -> Self {
        let text = text.into();
        let cursor = grapheme_boundary_at_or_after(&text, cursor.min(text.len()));
        Self { text, cursor }
    }

    /// The buffer.
    #[must_use]
    pub fn text(&self) -> &str {
        &self.text
    }

    /// The caret's byte offset.
    #[must_use]
    pub fn cursor(&self) -> usize {
        self.cursor
    }

    /// Whether the buffer is empty.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.text.is_empty()
    }
}

/// eve's `maskLine`: masks each grapheme with one bullet while preserving the caret's grapheme
/// position.
#[must_use]
pub fn mask_line(state: &LineState) -> LineState {
    let graphemes = state.text.graphemes(true).count();
    let before = state.text[..state.cursor].graphemes(true).count();
    LineState {
        text: "•".repeat(graphemes),
        // Each bullet is three bytes in UTF-8.
        cursor: before * "•".len(),
    }
}

/// eve's `insert`: inserts `value` at the caret and advances the caret past it.
#[must_use]
pub fn insert(state: &LineState, value: &str) -> LineState {
    if value.is_empty() {
        return state.clone();
    }
    let mut text = String::with_capacity(state.text.len() + value.len());
    text.push_str(&state.text[..state.cursor]);
    text.push_str(value);
    text.push_str(&state.text[state.cursor..]);
    let cursor = grapheme_boundary_at_or_after(&text, state.cursor + value.len());
    LineState { text, cursor }
}

/// eve's `backspace`: deletes the grapheme before the caret.
#[must_use]
pub fn backspace(state: &LineState) -> LineState {
    if state.cursor == 0 {
        return state.clone();
    }
    let cursor = previous_grapheme_boundary(&state.text, state.cursor);
    let mut text = String::with_capacity(state.text.len());
    text.push_str(&state.text[..cursor]);
    text.push_str(&state.text[state.cursor..]);
    let cursor = grapheme_boundary_at_or_after(&text, cursor);
    LineState { text, cursor }
}

/// eve's `deleteForward`: deletes the grapheme at the caret (Delete / Ctrl+D mid-line).
#[must_use]
pub fn delete_forward(state: &LineState) -> LineState {
    if state.cursor >= state.text.len() {
        return state.clone();
    }
    let end = next_grapheme_boundary(&state.text, state.cursor);
    let mut text = String::with_capacity(state.text.len());
    text.push_str(&state.text[..state.cursor]);
    text.push_str(&state.text[end..]);
    let cursor = grapheme_boundary_at_or_after(&text, state.cursor);
    LineState { text, cursor }
}

/// eve's `moveLeft`.
#[must_use]
pub fn move_left(state: &LineState) -> LineState {
    if state.cursor == 0 {
        return state.clone();
    }
    LineState {
        text: state.text.clone(),
        cursor: previous_grapheme_boundary(&state.text, state.cursor),
    }
}

/// eve's `moveRight`.
#[must_use]
pub fn move_right(state: &LineState) -> LineState {
    if state.cursor >= state.text.len() {
        return state.clone();
    }
    LineState {
        text: state.text.clone(),
        cursor: next_grapheme_boundary(&state.text, state.cursor),
    }
}

/// eve's `moveWordBackward` (Alt+B).
#[must_use]
pub fn move_word_backward(state: &LineState) -> LineState {
    let mut cursor = state.cursor;
    while cursor > 0 {
        let previous = previous_grapheme_boundary(&state.text, cursor);
        if is_word_character(&state.text[previous..cursor]) {
            break;
        }
        cursor = previous;
    }
    while cursor > 0 {
        let previous = previous_grapheme_boundary(&state.text, cursor);
        if !is_word_character(&state.text[previous..cursor]) {
            break;
        }
        cursor = previous;
    }
    if cursor == state.cursor {
        state.clone()
    } else {
        LineState {
            text: state.text.clone(),
            cursor,
        }
    }
}

/// eve's `moveWordForward` (Alt+F).
#[must_use]
pub fn move_word_forward(state: &LineState) -> LineState {
    let mut cursor = state.cursor;
    while cursor < state.text.len() {
        let next = next_grapheme_boundary(&state.text, cursor);
        if is_word_character(&state.text[cursor..next]) {
            break;
        }
        cursor = next;
    }
    while cursor < state.text.len() {
        let next = next_grapheme_boundary(&state.text, cursor);
        if !is_word_character(&state.text[cursor..next]) {
            break;
        }
        cursor = next;
    }
    if cursor == state.cursor {
        state.clone()
    } else {
        LineState {
            text: state.text.clone(),
            cursor,
        }
    }
}

/// eve's `moveHome` (Home / Ctrl+A).
#[must_use]
pub fn move_home(state: &LineState) -> LineState {
    let cursor = logical_line_start(&state.text, state.cursor);
    if cursor == state.cursor {
        state.clone()
    } else {
        LineState {
            text: state.text.clone(),
            cursor,
        }
    }
}

/// eve's `moveEnd` (End / Ctrl+E).
#[must_use]
pub fn move_end(state: &LineState) -> LineState {
    let cursor = logical_line_end(&state.text, state.cursor);
    if cursor == state.cursor {
        state.clone()
    } else {
        LineState {
            text: state.text.clone(),
            cursor,
        }
    }
}

/// eve's `killToEnd` (Ctrl+K).
#[must_use]
pub fn kill_to_end(state: &LineState) -> LineState {
    let line_end = logical_line_end(&state.text, state.cursor);
    if state.cursor >= line_end {
        return state.clone();
    }
    let mut text = String::with_capacity(state.text.len());
    text.push_str(&state.text[..state.cursor]);
    text.push_str(&state.text[line_end..]);
    LineState {
        text,
        cursor: state.cursor,
    }
}

/// eve's `killToStart` (Ctrl+U).
#[must_use]
pub fn kill_to_start(state: &LineState) -> LineState {
    let line_start = logical_line_start(&state.text, state.cursor);
    if state.cursor <= line_start {
        return state.clone();
    }
    let mut text = String::with_capacity(state.text.len());
    text.push_str(&state.text[..line_start]);
    text.push_str(&state.text[state.cursor..]);
    LineState {
        text,
        cursor: line_start,
    }
}

/// Deletes the span traversed by Alt+Left, including separators and newlines.
#[must_use]
pub fn delete_word_backward(state: &LineState) -> LineState {
    let start = move_word_backward(state).cursor();
    if start == state.cursor() {
        return state.clone();
    }
    let mut text = String::with_capacity(state.text().len());
    text.push_str(&state.text()[..start]);
    text.push_str(&state.text()[state.cursor()..]);
    LineState::with_cursor(text, start)
}

/// eve's `deleteWord` (Ctrl+W).
///
/// Bound to the current logical line, like [`kill_to_end`] / [`kill_to_start`]: Ctrl+W stops at
/// the line start instead of reaching up and merging the line above.
#[must_use]
pub fn delete_word(state: &LineState) -> LineState {
    if state.cursor == 0 {
        return state.clone();
    }
    let line_start = logical_line_start(&state.text, state.cursor);
    let mut start = state.cursor;
    while start > line_start {
        let previous = previous_grapheme_boundary(&state.text, start);
        if !is_whitespace(&state.text[previous..start]) {
            break;
        }
        start = previous;
    }
    while start > line_start {
        let previous = previous_grapheme_boundary(&state.text, start);
        if is_whitespace(&state.text[previous..start]) {
            break;
        }
        start = previous;
    }
    let mut text = String::with_capacity(state.text.len());
    text.push_str(&state.text[..start]);
    text.push_str(&state.text[state.cursor..]);
    let cursor = grapheme_boundary_at_or_after(&text, start);
    LineState { text, cursor }
}

fn logical_line_start(text: &str, cursor: usize) -> usize {
    if cursor == 0 {
        return 0;
    }
    text[..cursor].rfind('\n').map_or(0, |index| index + 1)
}

fn logical_line_end(text: &str, cursor: usize) -> usize {
    text[cursor..]
        .find('\n')
        .map_or(text.len(), |index| cursor + index)
}

/// Options for [`apply_line_editor_key`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct LineEditorOptions {
    /// Single-line inputs flatten pasted newlines and ignore Shift+Enter.
    pub multiline: bool,
}

/// eve's `applyLineEditorKey`: applies a key owned by the line editor.
///
/// Returns `None` when the key belongs to the surrounding controller (submit, cancel, history,
/// menus), which on a single-line input includes Shift+Enter.
#[must_use]
pub fn apply_line_editor_key(
    state: &LineState,
    key: &TerminalKey,
    options: LineEditorOptions,
) -> Option<LineState> {
    match key {
        TerminalKey::Text { value, .. } => Some(insert(
            state,
            &if options.multiline {
                value.clone()
            } else {
                value.replace('\n', " ")
            },
        )),
        TerminalKey::Newline => {
            if options.multiline {
                Some(insert(state, "\n"))
            } else {
                None
            }
        }
        TerminalKey::Backspace => Some(backspace(state)),
        TerminalKey::AltBackspace => Some(delete_word_backward(state)),
        TerminalKey::Delete => Some(delete_forward(state)),
        TerminalKey::Left | TerminalKey::CtrlB => Some(move_left(state)),
        TerminalKey::Right | TerminalKey::CtrlF => Some(move_right(state)),
        TerminalKey::AltB => Some(move_word_backward(state)),
        TerminalKey::AltF => Some(move_word_forward(state)),
        TerminalKey::Home | TerminalKey::CtrlA => Some(move_home(state)),
        TerminalKey::End | TerminalKey::CtrlE => Some(move_end(state)),
        TerminalKey::CtrlK => Some(kill_to_end(state)),
        TerminalKey::CtrlU => Some(kill_to_start(state)),
        TerminalKey::CtrlW => Some(delete_word(state)),
        _ => None,
    }
}

fn is_whitespace(text: &str) -> bool {
    !text.is_empty() && text.chars().all(char::is_whitespace)
}

fn is_word_character(text: &str) -> bool {
    static WORD_START: std::sync::LazyLock<regex::Regex> = std::sync::LazyLock::new(|| {
        regex::Regex::new(r"^[\p{L}\p{M}\p{N}_]").expect("static Unicode word predicate")
    });
    WORD_START.is_match(text)
}

/// The next grapheme boundary strictly after `offset`.
#[must_use]
pub fn next_grapheme_boundary(text: &str, offset: usize) -> usize {
    text.grapheme_indices(true)
        .map(|(start, grapheme)| start + grapheme.len())
        .find(|boundary| *boundary > offset)
        .unwrap_or(text.len())
}

/// The grapheme boundary strictly before `offset`.
#[must_use]
pub fn previous_grapheme_boundary(text: &str, offset: usize) -> usize {
    text.grapheme_indices(true)
        .map(|(start, _)| start)
        .rfind(|start| *start < offset)
        .unwrap_or(0)
}

/// The grapheme boundary at `offset`, or the next one after it.
#[must_use]
pub fn grapheme_boundary_at_or_after(text: &str, offset: usize) -> usize {
    if offset >= text.len() {
        return text.len();
    }
    if text.is_char_boundary(offset)
        && text
            .grapheme_indices(true)
            .any(|(start, _)| start == offset)
    {
        return offset;
    }
    next_grapheme_boundary(text, offset)
}

/// The portion of a line to draw within a column budget (eve's `VisibleLine`).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct VisibleLine {
    /// Text before the caret.
    pub before: String,
    /// The grapheme under the caret (empty at end of buffer).
    pub under: String,
    /// Text after the caret.
    pub after: String,
}

/// eve's `visibleLine`: the portion of `state.text` to draw within `budget` columns, split at the
/// caret so the renderer can highlight `under` without slicing a grapheme.
///
/// When the line is wider than `budget` it is windowed around the caret, marking truncated ends
/// with `ellipsis` so the caret is always visible.
#[must_use]
pub fn visible_line(state: &LineState, budget: usize, ellipsis: &str) -> VisibleLine {
    let width = budget.max(1);
    let text = &state.text;
    let cursor = state.cursor;
    let segments: Vec<(usize, &str)> = text.grapheme_indices(true).collect();
    let under_index = segments
        .iter()
        .position(|(start, _)| *start == cursor)
        .unwrap_or(segments.len());
    let under = segments
        .get(under_index)
        .map_or("", |(_, grapheme)| *grapheme);

    if input_text_width(text) <= width {
        return VisibleLine {
            before: text[..cursor].to_string(),
            under: under.to_string(),
            after: text[cursor + under.len()..].to_string(),
        };
    }

    let offset_of =
        |index: usize| -> usize { segments.get(index).map_or(text.len(), |(start, _)| *start) };
    let window_width = |start: usize, end: usize| -> usize {
        input_text_width(&text[offset_of(start)..offset_of(end)])
            + if start > 0 {
                input_text_width(ellipsis)
            } else {
                0
            }
            + if end < segments.len() {
                input_text_width(ellipsis)
            } else {
                0
            }
    };

    let mut start = under_index;
    let mut end = under_index + usize::from(!under.is_empty());
    let mut prefer_before = true;
    loop {
        let before_fits = start > 0 && window_width(start - 1, end) <= width;
        let after_fits = end < segments.len() && window_width(start, end + 1) <= width;
        if !before_fits && !after_fits {
            break;
        }
        if (prefer_before && before_fits) || !after_fits {
            start -= 1;
        } else {
            end += 1;
        }
        prefer_before = !prefer_before;
    }

    let start_offset = offset_of(start);
    let end_offset = offset_of(end);
    VisibleLine {
        before: format!(
            "{}{}",
            if start > 0 { ellipsis } else { "" },
            &text[start_offset..cursor]
        ),
        under: under.to_string(),
        after: format!(
            "{}{}",
            &text[cursor + under.len()..end_offset],
            if end < segments.len() { ellipsis } else { "" }
        ),
    }
}

/// One logical prompt row and the byte offset where it starts in the buffer.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PromptLogicalRow {
    /// The row's text, without its terminating newline.
    pub text: String,
    /// Where the row starts in the buffer.
    pub start: usize,
}

/// A multi-line prompt split into logical rows (eve's `PromptLayout`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PromptLayout {
    /// The rows.
    pub rows: Vec<PromptLogicalRow>,
    /// Which row the caret is on.
    pub caret_row: usize,
    /// The caret's byte offset within that row.
    pub caret_offset: usize,
}

/// eve's `layoutPromptInput`: splits a prompt buffer on newlines and locates the caret.
///
/// This function does not measure terminal columns or wrap rows; the renderer windows each
/// logical row to the available width.
#[must_use]
pub fn layout_prompt_input(state: &LineState) -> PromptLayout {
    let mut rows = Vec::new();
    let mut caret_row = 0usize;
    let mut caret_offset = 0usize;
    let mut start = 0usize;
    for text in state.text.split('\n') {
        // The caret sits on this line when it falls within [start, start + len]; the next line
        // begins one past the "\n", so the ranges never overlap.
        if state.cursor >= start && state.cursor <= start + text.len() {
            caret_row = rows.len();
            caret_offset = state.cursor - start;
        }
        rows.push(PromptLogicalRow {
            text: text.to_string(),
            start,
        });
        start += text.len() + 1;
    }
    PromptLayout {
        rows,
        caret_row,
        caret_offset,
    }
}

/// Which way [`move_prompt_line`] goes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PromptLineDirection {
    /// The previous logical line.
    Up,
    /// The next logical line.
    Down,
}

/// eve's `movePromptLine`: moves to the adjacent logical line, preserving the terminal column
/// where possible.
#[must_use]
pub fn move_prompt_line(state: &LineState, direction: PromptLineDirection) -> Option<LineState> {
    let layout = layout_prompt_input(state);
    let target_row = match direction {
        PromptLineDirection::Up => layout.caret_row.checked_sub(1)?,
        PromptLineDirection::Down => layout.caret_row + 1,
    };
    let target = layout.rows.get(target_row)?;
    let current = layout.rows.get(layout.caret_row)?;
    let column = input_text_width(&current.text[..layout.caret_offset]);
    Some(LineState {
        text: state.text.clone(),
        cursor: target.start + offset_at_visible_column(&target.text, column),
    })
}

/// eve's `PromptHistory`: in-memory, append-only prompt history with shell-style up/down
/// navigation.
///
/// Navigation is non-destructive: stepping back from the live line stashes the in-progress draft
/// and restores it when the user steps forward past the newest entry. Consecutive duplicate
/// submissions are collapsed.
#[derive(Clone, Debug, Default)]
pub struct PromptHistory {
    entries: Vec<String>,
    index: usize,
    draft: String,
}

impl PromptHistory {
    /// An empty history.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Records a submitted prompt (skips blanks and consecutive duplicates).
    pub fn add(&mut self, entry: &str) {
        if entry.trim().is_empty() {
            return;
        }
        if self.entries.last().is_some_and(|last| last == entry) {
            self.reset_cursor();
            return;
        }
        self.entries.push(entry.to_string());
        self.reset_cursor();
    }

    /// Resets navigation to the live line, stashing `draft` as the in-progress text.
    pub fn begin(&mut self, draft: &str) {
        self.index = self.entries.len();
        self.draft = draft.to_string();
    }

    /// The previous (older) entry, or `None` at the oldest entry.
    pub fn previous(&mut self, current_draft: &str) -> Option<String> {
        if self.entries.is_empty() {
            return None;
        }
        if self.index == self.entries.len() {
            self.draft = current_draft.to_string();
        }
        if self.index == 0 {
            return None;
        }
        self.index -= 1;
        self.entries.get(self.index).cloned()
    }

    /// The next (newer) entry, or the stashed draft once past the newest entry.
    ///
    /// Named for eve's `PromptHistory#next()`; this is a cursor over recorded entries, not an
    /// [`Iterator`] — stepping past the newest one yields the stashed draft rather than ending.
    #[allow(clippy::should_implement_trait)]
    pub fn next(&mut self) -> Option<String> {
        if self.index >= self.entries.len() {
            return None;
        }
        self.index += 1;
        if self.index == self.entries.len() {
            Some(self.draft.clone())
        } else {
            self.entries.get(self.index).cloned()
        }
    }

    /// Every recorded entry, oldest first.
    #[must_use]
    pub fn entries(&self) -> &[String] {
        &self.entries
    }

    fn reset_cursor(&mut self) {
        self.index = self.entries.len();
        self.draft.clear();
    }
}

/// How many kills [`KillRing`] remembers before dropping the oldest (eve's `KillRing` default
/// capacity).
const KILL_RING_CAPACITY: usize = 20;

/// The in-progress yank-pop cycle a [`KillRing`] is tracking (eve's `YankState`).
#[derive(Clone, Debug, PartialEq, Eq)]
struct YankState {
    state: LineState,
    start: usize,
    replacement_end: usize,
    ring_index: usize,
}

/// Session-local killed text shared by the renderer's line editors (eve's `KillRing`).
///
/// Ctrl+K/Ctrl+U/Ctrl+W push what they delete here; Ctrl+Y yanks the most recent entry back in,
/// and Alt+Y — while the just-yanked text is still selected and untouched — cycles it through
/// older entries. Any other key, including one the line editor itself does not act on (eve's
/// controller-owned keys such as a repaint), ends that cycle via [`Self::interrupt_yank`].
#[derive(Clone, Debug, Default)]
pub struct KillRing {
    entries: std::collections::VecDeque<String>,
    yank: Option<YankState>,
}

impl KillRing {
    /// An empty kill ring.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Forgets every kill and any in-progress yank-pop cycle.
    pub fn clear(&mut self) {
        self.entries.clear();
        self.yank = None;
    }

    /// eve's `KillRing#interruptYank`: any key other than Ctrl+Y/Alt+Y ends a yank-pop cycle, so
    /// a later Alt+Y starts fresh from the latest kill instead of cycling further.
    pub fn interrupt_yank(&mut self, key: &TerminalKey) {
        if !matches!(key, TerminalKey::CtrlY | TerminalKey::AltY) {
            self.yank = None;
        }
    }

    /// eve's `KillRing#apply`: applies `key` to `state`, recording what a kill deletes and
    /// serving Ctrl+Y/Alt+Y from what was previously killed.
    #[must_use]
    pub fn apply(
        &mut self,
        state: &LineState,
        key: &TerminalKey,
        options: LineEditorOptions,
    ) -> Option<LineState> {
        match key {
            TerminalKey::CtrlY => Some(self.yank_latest(state)),
            TerminalKey::AltY => Some(self.yank_previous(state)),
            _ => {
                self.yank = None;
                let next = apply_line_editor_key(state, key, options);
                if let Some(next) = &next {
                    self.record(killed_text(state, next, key));
                }
                next
            }
        }
    }

    fn record(&mut self, text: String) {
        if text.is_empty() || KILL_RING_CAPACITY == 0 {
            return;
        }
        self.entries.push_front(text);
        self.entries.truncate(KILL_RING_CAPACITY);
    }

    fn yank_latest(&mut self, state: &LineState) -> LineState {
        let Some(text) = self.entries.front().cloned() else {
            self.yank = None;
            return state.clone();
        };
        let next = insert(state, &text);
        self.yank = Some(YankState {
            state: next.clone(),
            start: state.cursor(),
            replacement_end: state.cursor() + text.len(),
            ring_index: 0,
        });
        next
    }

    fn yank_previous(&mut self, state: &LineState) -> LineState {
        let Some(yank) = &self.yank else {
            return state.clone();
        };
        if self.entries.len() < 2 || *state != yank.state {
            return state.clone();
        }
        let ring_index = (yank.ring_index + 1) % self.entries.len();
        let text = self.entries[ring_index].clone();
        let replacement_end = yank.start + text.len();
        let mut next_text = String::with_capacity(state.text().len());
        next_text.push_str(&state.text()[..yank.start]);
        next_text.push_str(&text);
        next_text.push_str(&state.text()[yank.replacement_end..]);
        let next = LineState::with_cursor(next_text, replacement_end);
        self.yank = Some(YankState {
            state: next.clone(),
            start: yank.start,
            replacement_end,
            ring_index,
        });
        next
    }
}

/// eve's `killedText`: the text a kill key removed, for [`KillRing::record`].
fn killed_text(before: &LineState, after: &LineState, key: &TerminalKey) -> String {
    match key {
        TerminalKey::CtrlK => {
            before.text[before.cursor..logical_line_end(&before.text, before.cursor)].to_string()
        }
        TerminalKey::CtrlU | TerminalKey::CtrlW => {
            before.text[after.cursor..before.cursor].to_string()
        }
        _ => String::new(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::stream_format::TextFraming;

    fn text(state: &LineState) -> (&str, usize) {
        (state.text(), state.cursor())
    }

    #[test]
    fn insert_and_delete_stay_on_grapheme_boundaries() {
        let state = line_of("a");
        let state = insert(&state, "é");
        assert_eq!(text(&state), ("aé", 3));
        let state = backspace(&state);
        assert_eq!(text(&state), ("a", 1));
        let state = insert(&state, "👩‍👩‍👧");
        let state = backspace(&state);
        assert_eq!(text(&state), ("a", 1));
    }

    #[test]
    fn delete_forward_and_cursor_moves() {
        let state = LineState::with_cursor("abc", 1);
        assert_eq!(text(&delete_forward(&state)), ("ac", 1));
        assert_eq!(text(&move_left(&state)), ("abc", 0));
        assert_eq!(text(&move_right(&state)), ("abc", 2));
        assert_eq!(
            text(&move_left(&LineState::with_cursor("abc", 0))),
            ("abc", 0)
        );
        assert_eq!(text(&move_right(&line_of("abc"))), ("abc", 3));
    }

    #[test]
    fn word_moves_skip_separators_then_the_word() {
        let state = line_of("foo bar  baz");
        let state = move_word_backward(&state);
        assert_eq!(state.cursor(), 9);
        let state = move_word_backward(&state);
        assert_eq!(state.cursor(), 4);
        let state = move_word_forward(&state);
        assert_eq!(state.cursor(), 7);
    }

    #[test]
    fn home_and_end_are_bound_to_the_logical_line() {
        let state = LineState::with_cursor("ab\ncd\nef", 4);
        assert_eq!(move_home(&state).cursor(), 3);
        assert_eq!(move_end(&state).cursor(), 5);
    }

    #[test]
    fn kills_are_bound_to_the_logical_line() {
        let state = LineState::with_cursor("ab\ncd\nef", 4);
        assert_eq!(text(&kill_to_end(&state)), ("ab\nc\nef", 4));
        assert_eq!(text(&kill_to_start(&state)), ("ab\nd\nef", 3));
    }

    #[test]
    fn upstream_terminal_editing_alt_backspace_uses_word_motion_span() {
        use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};
        let key = crate::stream_format::terminal_key_from_event(KeyEvent::new(
            KeyCode::Backspace,
            KeyModifiers::ALT,
        ));
        for (input, cursor, expected, next_cursor) in [
            (
                "one,  two_three 世界",
                "one,  two_three 世界".len(),
                "one,  two_three ",
                16,
            ),
            ("one,  two_three 世界", 16, "one,  世界", 6),
            ("e\u{301}lan vital", "e\u{301}lan".len(), " vital", 0),
            ("one\ntwo", 7, "one\n", 4),
            ("one\ntwo", 4, "two", 0),
            ("hello brave new world", 16, "hello brave world", 12),
            ("👩‍👩‍👧hello", "👩‍👩‍👧hello".len(), "👩‍👩‍👧", "👩‍👩‍👧".len()),
            ("one\n\u{301}", "one\n\u{301}".len(), "one\n", 4),
            ("one, \u{301}", "one, \u{301}".len(), "", 0),
            ("unchanged", 0, "unchanged", 0),
        ] {
            let state = LineState::with_cursor(input, cursor);
            let moved = move_word_backward(&state);
            let edited = apply_line_editor_key(&state, &key, LineEditorOptions { multiline: true })
                .expect("Alt+Backspace is owned by the text editor");
            assert_eq!(
                text(&edited),
                (expected, next_cursor),
                "input={input:?} cursor={cursor}"
            );
            assert_eq!(edited.cursor(), moved.cursor());
        }
        assert_eq!(
            move_word_forward(&LineState::with_cursor("one\n\u{301} next", 4)).cursor(),
            6
        );
        // Ctrl+W remains line-bound; Alt+Backspace crosses the same newline as Alt+Left.
        let state = LineState::with_cursor("one\ntwo", 4);
        assert_eq!(text(&delete_word(&state)), ("one\ntwo", 4));
    }

    #[test]
    fn ctrl_w_stops_at_the_line_start() {
        let state = line_of("ab\nfoo bar");
        assert_eq!(text(&delete_word(&state)), ("ab\nfoo ", 7));
        let state = LineState::with_cursor("ab\nfoo", 6);
        let state = delete_word(&state);
        assert_eq!(text(&state), ("ab\n", 3));
        assert_eq!(text(&delete_word(&state)), ("ab\n", 3));
    }

    #[test]
    fn single_line_inputs_flatten_pastes_and_ignore_shift_enter() {
        let state = empty_line();
        let paste = TerminalKey::Text {
            value: "a\nb".into(),
            framing: TextFraming::BracketedPaste,
        };
        let flattened = apply_line_editor_key(&state, &paste, LineEditorOptions::default())
            .expect("text is owned by the editor");
        assert_eq!(flattened.text(), "a b");
        assert!(
            apply_line_editor_key(&state, &TerminalKey::Newline, LineEditorOptions::default())
                .is_none()
        );

        let multiline = LineEditorOptions { multiline: true };
        assert_eq!(
            apply_line_editor_key(&state, &paste, multiline)
                .expect("text")
                .text(),
            "a\nb"
        );
        assert_eq!(
            apply_line_editor_key(&state, &TerminalKey::Newline, multiline)
                .expect("newline")
                .text(),
            "\n"
        );
    }

    #[test]
    fn controller_keys_are_declined() {
        let state = line_of("x");
        for key in [
            TerminalKey::Enter,
            TerminalKey::Up,
            TerminalKey::Escape,
            TerminalKey::Tab,
            TerminalKey::CtrlC,
        ] {
            assert!(apply_line_editor_key(&state, &key, LineEditorOptions::default()).is_none());
        }
    }

    #[test]
    fn masking_preserves_the_caret_grapheme_position() {
        let masked = mask_line(&LineState::with_cursor("héllo", 3));
        assert_eq!(masked.text(), "•••••");
        assert_eq!(masked.text()[..masked.cursor()].graphemes(true).count(), 2);
    }

    #[test]
    fn short_lines_are_not_windowed() {
        let visible = visible_line(&LineState::with_cursor("abc", 1), 40, "…");
        assert_eq!(
            visible,
            VisibleLine {
                before: "a".into(),
                under: "b".into(),
                after: "c".into()
            }
        );
    }

    #[test]
    fn long_lines_window_around_the_caret() {
        let state = LineState::with_cursor("0123456789abcdefghij", 10);
        let visible = visible_line(&state, 9, "…");
        assert!(visible.before.starts_with('…'));
        assert_eq!(visible.under, "a");
        assert!(visible.after.ends_with('…'));
        let width = input_text_width(&visible.before)
            + input_text_width(&visible.under)
            + input_text_width(&visible.after);
        assert!(width <= 9, "windowed line is {width} cells wide");
    }

    #[test]
    fn caret_at_end_has_no_under_grapheme() {
        let visible = visible_line(&line_of("abc"), 40, "…");
        assert_eq!(visible.under, "");
        assert_eq!(visible.before, "abc");
    }

    #[test]
    fn layout_splits_rows_and_finds_the_caret() {
        let layout = layout_prompt_input(&LineState::with_cursor("ab\ncd", 4));
        assert_eq!(layout.rows.len(), 2);
        assert_eq!(layout.rows[1].start, 3);
        assert_eq!(layout.caret_row, 1);
        assert_eq!(layout.caret_offset, 1);
    }

    #[test]
    fn line_moves_preserve_the_column_and_stop_at_the_edges() {
        let state = LineState::with_cursor("abcd\nx", 3);
        let down = move_prompt_line(&state, PromptLineDirection::Down).expect("down");
        assert_eq!(down.cursor(), 6);
        assert!(move_prompt_line(&down, PromptLineDirection::Down).is_none());
        let up = move_prompt_line(&down, PromptLineDirection::Up).expect("up");
        assert_eq!(up.cursor(), 1);
        assert!(
            move_prompt_line(&LineState::with_cursor("a", 0), PromptLineDirection::Up).is_none()
        );
    }

    #[test]
    fn history_collapses_duplicates_and_restores_the_draft() {
        let mut history = PromptHistory::new();
        history.add("first");
        history.add("second");
        history.add("second");
        history.add("   ");
        assert_eq!(history.entries(), ["first", "second"]);

        history.begin("draft");
        assert_eq!(history.previous("draft").as_deref(), Some("second"));
        assert_eq!(history.previous("draft").as_deref(), Some("first"));
        assert_eq!(history.previous("draft"), None);
        assert_eq!(history.next().as_deref(), Some("second"));
        assert_eq!(history.next().as_deref(), Some("draft"));
        assert_eq!(history.next(), None);
    }

    #[test]
    fn empty_history_navigates_nowhere() {
        let mut history = PromptHistory::new();
        assert_eq!(history.previous("x"), None);
        assert_eq!(history.next(), None);
    }
}

#[cfg(test)]
mod eve_tests;
