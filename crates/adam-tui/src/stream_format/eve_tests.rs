//! 1:1 ports of eve's `cli/dev/tui/stream-format.test.ts`.
//!
//! eve decodes raw stdin bytes itself (`nextKey`/`parseKey`); adam receives crossterm's decoded
//! events, so the `parseKey` cases are ported against [`terminal_key_from_event`] /
//! [`terminal_key_from_paste`] (the decoded key they must produce). The byte-level tokenizer
//! cases (`nextKey`: partial CSI/SS3/OSC buffering) and eve's `takeUntil` async-iterator helper
//! have no adam counterpart — crossterm owns tokenizing and `tokio::select!` owns stream
//! cancellation — and are recorded as adapted in `docs/TEST-PARITY.md`.

use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};

use super::*;

fn key(code: KeyCode, modifiers: KeyModifiers) -> TerminalKey {
    terminal_key_from_event(KeyEvent::new(code, modifiers))
}

fn flow(input: u64, output: u64, context_size: Option<u64>) -> String {
    format_token_flow(
        TokenFlow {
            input_tokens: input,
            output_tokens: output,
            context_size,
        },
        "↑",
        "↓",
    )
}

/// "keeps newlines and tabs but drops other control characters and ESC"
#[test]
fn keeps_newlines_and_tabs_but_drops_other_control_characters_and_esc() {
    assert_eq!(sanitize_pasted_text("a\tb\nc"), "a\tb\nc");
    assert_eq!(sanitize_pasted_text("a\x1b[31mb\x07c"), "a[31mbc");
}

/// "normalizes CRLF and lone CR to LF"
#[test]
fn normalizes_crlf_and_lone_cr_to_lf() {
    assert_eq!(sanitize_pasted_text("a\r\nb\rc"), "a\nb\nc");
}

/// "drops C1 control bytes that terminals read as control introducers"
#[test]
fn drops_c1_control_bytes_that_terminals_read_as_control_introducers() {
    assert_eq!(sanitize_pasted_text("a\u{9b}b\u{9d}c"), "abc");
}

/// "flags a paste whose end marker hasn't arrived, and clears once it has"
#[test]
fn flags_a_paste_whose_end_marker_hasnt_arrived_and_clears_once_it_has() {
    assert!(is_incomplete_paste("\x1b[200~partial"));
    assert!(!is_incomplete_paste("\x1b[200~done\x1b[201~"));
    assert!(!is_incomplete_paste("plain text"));
}

/// "strips the start marker so recovery can read the buffered payload"
#[test]
fn strips_the_start_marker_so_recovery_can_read_the_buffered_payload() {
    assert_eq!(strip_paste_start("\x1b[200~oops"), "oops");
    assert_eq!(strip_paste_start("no marker"), "no marker");
}

/// "keeps small counts plain and abbreviates with one trimmed decimal"
#[test]
fn keeps_small_counts_plain_and_abbreviates_with_one_trimmed_decimal() {
    for (count, expected) in [
        (0, "0"),
        (999, "999"),
        (4_000, "4K"),
        (4_300, "4.3K"),
        (394_400, "394.4K"),
        (1_200_000, "1.2M"),
    ] {
        assert_eq!(format_compact_token_count(count), expected);
    }
}

/// "renders the up/down flow"
#[test]
fn renders_the_up_down_flow() {
    assert_eq!(flow(394_400, 4_300, None), "↑ 394.4K ↓ 4.3K");
}

/// "appends the context-fill percentage only when the context size is known"
#[test]
fn appends_the_context_fill_percentage_only_when_the_context_size_is_known() {
    assert_eq!(flow(24_000, 300, Some(200_000)), "↑ 24K ↓ 300 12%");
    assert_eq!(flow(0, 0, None), "↑ 0 ↓ 0");
}

/// "scales through seconds, minutes, and hours"
#[test]
fn scales_through_seconds_minutes_and_hours() {
    for (elapsed, expected) in [
        (400, "1s"),
        (42_000, "42s"),
        (204_000, "3min 24s"),
        (300_000, "5min"),
        (4_320_000, "1h 12min"),
        (3_600_000, "1h"),
    ] {
        assert_eq!(format_turn_duration(elapsed), expected);
    }
}

/// "decodes Shift+Enter as a newline while a bare Enter still submits"
#[test]
fn decodes_shift_enter_as_a_newline_while_a_bare_enter_still_submits() {
    assert_eq!(
        key(KeyCode::Enter, KeyModifiers::SHIFT),
        TerminalKey::Newline
    );
    assert_eq!(key(KeyCode::Enter, KeyModifiers::NONE), TerminalKey::Enter);
}

/// "decodes a bracketed paste as one token, preserving newlines"
#[test]
fn decodes_a_bracketed_paste_as_one_token_preserving_newlines() {
    assert_eq!(
        terminal_key_from_paste("first\nsecond"),
        TerminalKey::Text {
            value: "first\nsecond".into(),
            framing: TextFraming::BracketedPaste,
        }
    );
}

/// "sanitizes the paste payload as it decodes, not just at insert time"
#[test]
fn sanitizes_the_paste_payload_as_it_decodes_not_just_at_insert_time() {
    assert_eq!(
        terminal_key_from_paste("a\x1b[31mb\x07c"),
        TerminalKey::Text {
            value: "a[31mbc".into(),
            framing: TextFraming::BracketedPaste,
        }
    );
}

/// "decodes Alt+B/F as complete readline word-movement chords"
#[test]
fn decodes_alt_b_f_as_complete_readline_word_movement_chords() {
    assert_eq!(
        key(KeyCode::Char('b'), KeyModifiers::ALT),
        TerminalKey::AltB
    );
    assert_eq!(
        key(KeyCode::Char('F'), KeyModifiers::ALT),
        TerminalKey::AltF
    );
}

/// "decodes a lone control byte"
#[test]
fn decodes_a_lone_control_byte() {
    assert_eq!(key(KeyCode::Enter, KeyModifiers::NONE), TerminalKey::Enter);
    assert_eq!(
        key(KeyCode::Backspace, KeyModifiers::NONE),
        TerminalKey::Backspace
    );
}

/// "decodes ctrl-b/f/n/p for emacs-style navigation"
#[test]
fn decodes_ctrl_b_f_n_p_for_emacs_style_navigation() {
    for (character, expected) in [
        ('b', TerminalKey::CtrlB),
        ('f', TerminalKey::CtrlF),
        ('n', TerminalKey::CtrlN),
        ('p', TerminalKey::CtrlP),
    ] {
        assert_eq!(
            key(KeyCode::Char(character), KeyModifiers::CONTROL),
            expected
        );
    }
}

/// "decodes common modified-arrow word-movement sequences"
#[test]
fn decodes_common_modified_arrow_word_movement_sequences() {
    // `ESC [1;3D` (Alt+Left), `ESC [1;5C` (Ctrl+Right), `ESC [5D` (Ctrl+Left).
    assert_eq!(key(KeyCode::Left, KeyModifiers::ALT), TerminalKey::AltB);
    assert_eq!(
        key(KeyCode::Right, KeyModifiers::CONTROL),
        TerminalKey::AltF
    );
    assert_eq!(key(KeyCode::Left, KeyModifiers::CONTROL), TerminalKey::AltB);
}

/// "preserves printable text while removing C0 controls and DEL"
#[test]
fn preserves_printable_text_while_removing_c0_controls_and_del() {
    assert_eq!(
        strip_prompt_control_characters("safe\u{1b}[2Jafter\nnext\tvalue\u{7f}"),
        "safe[2Jafternextvalue"
    );
}
