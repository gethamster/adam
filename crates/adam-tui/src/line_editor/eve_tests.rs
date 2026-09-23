//! 1:1 ports of eve's `cli/dev/tui/line-editor.test.ts`.
//!
//! eve's cursor counts UTF-16 code units; adam's counts UTF-8 bytes, so offsets inside
//! non-ASCII text are the byte equivalents of eve's (each noted where it differs).

use super::*;
use crate::stream_format::TextFraming;

fn at(text: &str, cursor: usize) -> LineState {
    LineState::with_cursor(text, cursor)
}

fn key_text(value: &str) -> TerminalKey {
    TerminalKey::Text {
        value: value.into(),
        framing: TextFraming::Unframed,
    }
}

const SINGLE: LineEditorOptions = LineEditorOptions { multiline: false };
const MULTI: LineEditorOptions = LineEditorOptions { multiline: true };

/// "inserts at the caret and advances it"
#[test]
fn inserts_at_the_caret_and_advances_it() {
    let line = move_left(&line_of("helo"));
    assert_eq!(insert(&line, "l"), at("hello", 4));
}

/// "allows newlines only in multiline inputs"
#[test]
fn allows_newlines_only_in_multiline_inputs() {
    let paste = TerminalKey::Text {
        value: "one\ntwo".into(),
        framing: TextFraming::BracketedPaste,
    };
    assert_eq!(
        apply_line_editor_key(&line_of(""), &paste, MULTI),
        Some(at("one\ntwo", 7))
    );
    assert_eq!(
        apply_line_editor_key(&line_of(""), &paste, SINGLE),
        Some(at("one two", 7))
    );
    assert_eq!(
        apply_line_editor_key(&line_of("a"), &TerminalKey::Newline, MULTI),
        Some(at("a\n", 2))
    );
    assert_eq!(
        apply_line_editor_key(&line_of("a"), &TerminalKey::Newline, SINGLE),
        None
    );
}

/// "backspaces the character before the caret"
#[test]
fn backspaces_the_character_before_the_caret() {
    assert_eq!(backspace(&at("abc", 2)), at("ac", 1));
}

/// "moves and deletes by grapheme instead of UTF-16 code unit"
#[test]
fn moves_and_deletes_by_grapheme_instead_of_utf16_code_unit() {
    let family = "👨‍👩‍👧‍👦";
    let text = format!("A{family}B");
    let before_b = 1 + family.len();
    assert_eq!(move_left(&at(&text, before_b)), at(&text, 1));
    assert_eq!(move_right(&at(&text, 1)), at(&text, before_b));
    assert_eq!(backspace(&at(&text, before_b)), at("AB", 1));
    assert_eq!(delete_forward(&at(&text, 1)), at("AB", 1));
    // eve's cursor 3 (after `e` + U+0301) is byte 4.
    assert_eq!(backspace(&at("Ae\u{301}B", 4)), at("AB", 1));
}

/// "keeps the cursor on a grapheme boundary when insertion joins characters"
#[test]
fn keeps_the_cursor_on_a_grapheme_boundary_when_insertion_joins_characters() {
    // eve's cursors 2 and 5 are bytes 4 and 11.
    let joined = insert(&at("👨👩", 4), "\u{200d}");
    assert_eq!(joined.text(), "👨‍👩");
    assert_eq!(joined.cursor(), 11);
}

/// "backspace at the start is a no-op"
#[test]
fn backspace_at_the_start_is_a_no_op() {
    let line = at("abc", 0);
    assert_eq!(backspace(&line), line);
}

/// "forward-deletes the character at the caret"
#[test]
fn forward_deletes_the_character_at_the_caret() {
    assert_eq!(delete_forward(&at("abc", 1)), at("ac", 1));
    let at_end = at("abc", 3);
    assert_eq!(delete_forward(&at_end), at_end);
}

/// "moves the caret left/right within bounds"
#[test]
fn moves_the_caret_left_right_within_bounds() {
    assert_eq!(move_left(&at("ab", 0)), at("ab", 0));
    assert_eq!(move_right(&at("ab", 2)), at("ab", 2));
    assert_eq!(move_right(&at("ab", 1)), at("ab", 2));
}

/// "moves backward and forward by readline-style words"
#[test]
fn moves_backward_and_forward_by_readline_style_words() {
    let text = "one,  two_three 世界";
    let end = text.len();
    assert_eq!(move_word_forward(&at(text, 0)), at(text, 3));
    assert_eq!(move_word_forward(&at(text, 3)), at(text, 15));
    assert_eq!(move_word_forward(&at(text, 15)), at(text, end));
    assert_eq!(move_word_backward(&at(text, end)), at(text, 16));
    assert_eq!(move_word_backward(&at(text, 16)), at(text, 6));
    assert_eq!(move_word_backward(&at(text, 6)), at(text, 0));
}

/// "moves by whole graphemes when words contain combining characters"
#[test]
fn moves_by_whole_graphemes_when_words_contain_combining_characters() {
    let text = "e\u{301}lan vital";
    // eve's cursor 5 (after `élan`) is byte 6.
    assert_eq!(move_word_forward(&at(text, 0)), at(text, 6));
    assert_eq!(move_word_backward(&at(text, 6)), at(text, 0));
}

/// "jumps home and end"
#[test]
fn jumps_home_and_end() {
    assert_eq!(move_home(&at("abc", 2)), at("abc", 0));
    assert_eq!(move_end(&at("abc", 0)), at("abc", 3));
    assert_eq!(move_home(&at("\nsecond", 0)), at("\nsecond", 0));
    assert_eq!(move_home(&at("one\ntwo", 6)), at("one\ntwo", 4));
    assert_eq!(move_end(&at("one\ntwo", 1)), at("one\ntwo", 3));
}

/// "kills to the end and to the start"
#[test]
fn kills_to_the_end_and_to_the_start() {
    assert_eq!(kill_to_end(&at("hello world", 5)), at("hello", 5));
    assert_eq!(kill_to_start(&at("hello world", 6)), at("world", 0));
    assert_eq!(kill_to_end(&at("one\ntwo", 0)), at("\ntwo", 0));
    assert_eq!(kill_to_end(&at("one\ntwo", 3)), at("one\ntwo", 3));
    assert_eq!(kill_to_start(&at("one\ntwo", 7)), at("one\n", 4));
    assert_eq!(kill_to_start(&at("one\ntwo", 4)), at("one\ntwo", 4));
}

/// "deletes the previous word"
#[test]
fn deletes_the_previous_word() {
    assert_eq!(delete_word(&at("one two three", 13)), at("one two ", 8));
    assert_eq!(delete_word(&at("trailing   ", 11)), at("", 0));
}

/// "bounds delete-word to the current line"
#[test]
fn bounds_delete_word_to_the_current_line() {
    assert_eq!(delete_word(&at("one\ntwo", 7)), at("one\n", 4));
    assert_eq!(delete_word(&at("one\ntwo", 4)), at("one\ntwo", 4));
}

/// "routes editing keys while leaving controller keys unhandled"
#[test]
fn routes_editing_keys_while_leaving_controller_keys_unhandled() {
    let line = at("abc", 1);
    assert_eq!(
        apply_line_editor_key(&line, &key_text("X"), SINGLE),
        Some(at("aXbc", 2))
    );
    assert_eq!(
        apply_line_editor_key(&line, &TerminalKey::CtrlE, SINGLE),
        Some(at("abc", 3))
    );
    assert_eq!(
        apply_line_editor_key(&line, &TerminalKey::CtrlF, SINGLE),
        Some(at("abc", 2))
    );
    assert_eq!(
        apply_line_editor_key(&line, &TerminalKey::CtrlB, SINGLE),
        Some(at("abc", 0))
    );
    assert_eq!(
        apply_line_editor_key(&line_of("one two"), &TerminalKey::AltB, SINGLE),
        Some(at("one two", 4))
    );
    assert_eq!(
        apply_line_editor_key(&at("one two", 0), &TerminalKey::AltF, SINGLE),
        Some(at("one two", 3))
    );
    assert_eq!(
        apply_line_editor_key(&line, &TerminalKey::Enter, SINGLE),
        None
    );
    assert_eq!(
        apply_line_editor_key(&line, &TerminalKey::Escape, SINGLE),
        None
    );
}

fn visible(before: &str, under: &str, after: &str) -> VisibleLine {
    VisibleLine {
        before: before.into(),
        under: under.into(),
        after: after.into(),
    }
}

/// "shows the whole line when it fits, split at the caret"
#[test]
fn shows_the_whole_line_when_it_fits_split_at_the_caret() {
    assert_eq!(
        visible_line(&at("hello", 2), 80, "…"),
        visible("he", "l", "lo")
    );
}

/// "keeps the grapheme under the caret intact"
#[test]
fn keeps_the_grapheme_under_the_caret_intact() {
    assert_eq!(
        visible_line(&at("A👨‍👩‍👧‍👦B", 1), 80, "…"),
        visible("A", "👨‍👩‍👧‍👦", "B")
    );
}

/// "windows a long line and keeps the caret visible"
#[test]
fn windows_a_long_line_and_keeps_the_caret_visible() {
    let text = "0123456789abcdef";
    let line = visible_line(&at(text, text.len()), 6, "…");
    let shown = format!("{}{}{}", line.before, line.under, line.after);
    assert_eq!(shown.chars().count(), 6);
    assert_eq!(line.after, "");
    assert!(shown.starts_with('…'));
}

/// "marks a truncated tail when the caret is near the start"
#[test]
fn marks_a_truncated_tail_when_the_caret_is_near_the_start() {
    let line = visible_line(&at("0123456789abcdef", 0), 6, "…");
    assert_eq!(line.before, "");
    assert!(format!("{}{}{}", line.before, line.under, line.after).ends_with('…'));
}

/// "cycles back through previous entries with up, then forward with down"
#[test]
fn cycles_back_through_previous_entries_with_up_then_forward_with_down() {
    let mut history = PromptHistory::new();
    history.add("first");
    history.add("second");
    history.begin("draft");
    assert_eq!(history.previous("draft").as_deref(), Some("second"));
    assert_eq!(history.previous("second").as_deref(), Some("first"));
    assert_eq!(history.previous("first"), None);
    assert_eq!(history.next().as_deref(), Some("second"));
    assert_eq!(history.next().as_deref(), Some("draft"));
    assert_eq!(history.next(), None);
}

/// "ignores blank entries and consecutive duplicates"
#[test]
fn ignores_blank_entries_and_consecutive_duplicates() {
    let mut history = PromptHistory::new();
    history.add("   ");
    history.add("hello");
    history.add("hello");
    history.begin("");
    assert_eq!(history.previous("").as_deref(), Some("hello"));
    assert_eq!(history.previous("hello"), None);
}

fn rows(layout: &PromptLayout) -> Vec<(String, usize)> {
    layout
        .rows
        .iter()
        .map(|row| (row.text.clone(), row.start))
        .collect()
}

/// "keeps a short single line as one row with the caret in place"
#[test]
fn keeps_a_short_single_line_as_one_row_with_the_caret_in_place() {
    let layout = layout_prompt_input(&at("hello", 2));
    assert_eq!(rows(&layout), vec![("hello".to_string(), 0)]);
    assert_eq!((layout.caret_row, layout.caret_offset), (0, 2));
}

/// "breaks on embedded newlines, one row per logical line"
#[test]
fn breaks_on_embedded_newlines_one_row_per_logical_line() {
    let layout = layout_prompt_input(&at("ab\ncd", 4));
    assert_eq!(
        rows(&layout),
        vec![("ab".to_string(), 0), ("cd".to_string(), 3)]
    );
    assert_eq!((layout.caret_row, layout.caret_offset), (1, 1));
}

/// "places the caret at the end of a line when it sits on the newline"
#[test]
fn places_the_caret_at_the_end_of_a_line_when_it_sits_on_the_newline() {
    let layout = layout_prompt_input(&at("ab\ncd", 2));
    assert_eq!((layout.caret_row, layout.caret_offset), (0, 2));
}

/// "keeps blank lines as their own row"
#[test]
fn keeps_blank_lines_as_their_own_row() {
    let layout = layout_prompt_input(&at("a\n\nb", 3));
    assert_eq!(
        rows(&layout),
        vec![
            ("a".to_string(), 0),
            (String::new(), 2),
            ("b".to_string(), 3)
        ]
    );
    assert_eq!(layout.caret_row, 2);
}

/// "does not wrap a long line; it stays one row for the renderer to clip"
#[test]
fn does_not_wrap_a_long_line_it_stays_one_row_for_the_renderer_to_clip() {
    let layout = layout_prompt_input(&at("abcdefgh", 5));
    assert_eq!(rows(&layout), vec![("abcdefgh".to_string(), 0)]);
    assert_eq!((layout.caret_row, layout.caret_offset), (0, 5));
}

/// "moves between rows by terminal column without splitting graphemes"
#[test]
fn moves_between_rows_by_terminal_column_without_splitting_graphemes() {
    // eve's cursors 5→1 and 6→3 are bytes 7→3 and 7→4.
    assert_eq!(
        move_prompt_line(&at("界x\nab", 7), PromptLineDirection::Up),
        Some(at("界x\nab", 3))
    );
    assert_eq!(
        move_prompt_line(&at("e\u{301}x\nab", 7), PromptLineDirection::Up),
        Some(at("e\u{301}x\nab", 4))
    );
}
