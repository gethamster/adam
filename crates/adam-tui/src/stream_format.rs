//! Port of eve's `cli/dev/tui/stream-format.ts`: key decoding and status-text formatting.
//!
//! Pure helpers shared by the terminal renderer, kept apart from it so the presentation class
//! stays focused on painting.
//!
//! adam reads keys through `crossterm`, which already decodes CSI/SS3 sequences, so
//! [`TerminalKey`] is produced by [`terminal_key_from_event`] rather than by a hand-rolled
//! tokenizer — but bracketed paste, OSC replies and the sanitizers stay, because the *policy*
//! they encode (what a paste may contain, what reaches the prompt) is the TUI's, not the
//! terminal library's.

use crossterm::event::{KeyCode, KeyEvent, KeyModifiers};

use crate::types::AssistantResponseStatsMode;

/// How text reached the editor. Terminal framing, not proof that the text came from a physical
/// keypress.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum TextFraming {
    /// Ordinary typing.
    Unframed,
    /// Wrapped in DEC private mode 2004 paste markers.
    BracketedPaste,
}

/// One decoded key (eve's `TerminalKey`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TerminalKey {
    /// Literal text.
    Text {
        /// The text.
        value: String,
        /// How it was framed.
        framing: TextFraming,
    },
    /// Shift+Enter / Alt+Enter: insert a newline instead of submitting.
    Newline,
    /// Backspace.
    Backspace,
    /// Option/Alt+Backspace: delete to the previous readline word boundary.
    AltBackspace,
    /// Delete.
    Delete,
    /// Enter.
    Enter,
    /// Up arrow.
    Up,
    /// Down arrow.
    Down,
    /// Left arrow.
    Left,
    /// Right arrow.
    Right,
    /// Home.
    Home,
    /// End.
    End,
    /// Tab.
    Tab,
    /// Escape.
    Escape,
    /// A mouse press or release.
    Mouse {
        /// Whether the button went down or up.
        action: MouseAction,
        /// SGR button code (0 = left).
        button: u8,
        /// 1-based column.
        x: u16,
        /// 1-based row.
        y: u16,
    },
    /// Ctrl+A.
    CtrlA,
    /// Ctrl+B.
    CtrlB,
    /// Ctrl+E.
    CtrlE,
    /// Ctrl+F.
    CtrlF,
    /// Ctrl+D.
    CtrlD,
    /// Alt+B.
    AltB,
    /// Alt+F.
    AltF,
    /// Ctrl+K.
    CtrlK,
    /// Ctrl+N.
    CtrlN,
    /// Ctrl+P.
    CtrlP,
    /// Ctrl+U.
    CtrlU,
    /// Ctrl+W.
    CtrlW,
    /// Ctrl+L.
    CtrlL,
    /// Ctrl+R.
    CtrlR,
    /// Ctrl+C.
    CtrlC,
    /// Ctrl+Y: yanks the most recently killed text (eve's `ctrl-y`).
    CtrlY,
    /// Alt+Y: cycles the yank back through the kill ring (eve's `alt-y`).
    AltY,
    /// An OSC sequence from the terminal (`ESC ] … BEL`/`ST`) — a reply to a query such as the
    /// OSC 11 background-color probe, never a keypress. The value is the payload between the
    /// opener and the terminator.
    Osc {
        /// The payload.
        value: String,
    },
    /// Something the TUI does not act on.
    Ignore,
}

/// Whether a mouse button went down or up.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum MouseAction {
    /// Button down.
    Press,
    /// Button up.
    Release,
}

/// Bracketed-paste start marker (DEC private mode 2004).
pub const PASTE_START: &str = "\x1b[200~";
/// Bracketed-paste end marker.
pub const PASTE_END: &str = "\x1b[201~";

/// eve's `sanitizePastedText`.
///
/// Preserves newlines and tabs, normalizes CR and CRLF to LF, and drops C0, DEL and C1 controls.
/// This prevents escape injection, not display spoofing by bidi or zero-width characters.
#[must_use]
pub fn sanitize_pasted_text(text: &str) -> String {
    let normalized = text.replace("\r\n", "\n").replace('\r', "\n");
    normalized
        .chars()
        .filter(|character| {
            if *character == '\n' || *character == '\t' {
                return true;
            }
            let code = *character as u32;
            !(code < 0x20 || code == 0x7f || (0x80..=0x9f).contains(&code))
        })
        .collect()
}

/// eve's `isIncompletePaste`: a bracketed paste whose closing marker has not arrived.
#[must_use]
pub fn is_incomplete_paste(buffer: &str) -> bool {
    buffer.starts_with(PASTE_START) && !buffer[PASTE_START.len()..].contains(PASTE_END)
}

/// eve's `stripPasteStart`: drops a leading bracketed-paste start marker.
#[must_use]
pub fn strip_paste_start(buffer: &str) -> &str {
    buffer.strip_prefix(PASTE_START).unwrap_or(buffer)
}

/// eve's `isIncompleteOsc`: a buffer that opens an OSC sequence whose terminator has not arrived.
#[must_use]
pub fn is_incomplete_osc(buffer: &str) -> bool {
    buffer.starts_with("\x1b]") && !buffer[2..].contains('\x07') && !buffer[2..].contains("\x1b\\")
}

/// eve's `stripPromptControlCharacters`: removes C0 controls and DEL from text intended for the
/// prompt.
#[must_use]
pub fn strip_prompt_control_characters(text: &str) -> String {
    text.chars()
        .filter(|character| *character >= ' ' && *character != '\u{7f}')
        .collect()
}

/// Maps a `crossterm` key event onto eve's [`TerminalKey`] vocabulary.
///
/// Shift+Enter and Alt+Enter become [`TerminalKey::Newline`]; the readline bindings eve names
/// map to their own variants; anything else that produces a character becomes
/// [`TerminalKey::Text`].
#[must_use]
pub fn terminal_key_from_event(event: KeyEvent) -> TerminalKey {
    let control = event.modifiers.contains(KeyModifiers::CONTROL);
    let alt = event.modifiers.contains(KeyModifiers::ALT);
    let shift = event.modifiers.contains(KeyModifiers::SHIFT);
    match event.code {
        KeyCode::Enter if shift || alt => TerminalKey::Newline,
        KeyCode::Enter => TerminalKey::Enter,
        KeyCode::Backspace if alt => TerminalKey::AltBackspace,
        // crossterm represents ESC+BS as Ctrl+Alt+H, and kitty CSI8;3u as Alt+BS.
        KeyCode::Char('h') if alt && control => TerminalKey::AltBackspace,
        KeyCode::Char('\u{8}' | '\u{7f}') if alt => TerminalKey::AltBackspace,
        KeyCode::Backspace => TerminalKey::Backspace,
        KeyCode::Delete => TerminalKey::Delete,
        KeyCode::Up => TerminalKey::Up,
        KeyCode::Down => TerminalKey::Down,
        // Modified arrows are readline word movement (eve's `ESC [1;3D`, `ESC [1;5C`, `ESC [5D`).
        KeyCode::Left if alt || control => TerminalKey::AltB,
        KeyCode::Right if alt || control => TerminalKey::AltF,
        KeyCode::Left => TerminalKey::Left,
        KeyCode::Right => TerminalKey::Right,
        KeyCode::Home => TerminalKey::Home,
        KeyCode::End => TerminalKey::End,
        KeyCode::Tab | KeyCode::BackTab => TerminalKey::Tab,
        KeyCode::Esc => TerminalKey::Escape,
        KeyCode::Char(character) if control => match character.to_ascii_lowercase() {
            'a' => TerminalKey::CtrlA,
            'b' => TerminalKey::CtrlB,
            'c' => TerminalKey::CtrlC,
            'd' => TerminalKey::CtrlD,
            'e' => TerminalKey::CtrlE,
            'f' => TerminalKey::CtrlF,
            'k' => TerminalKey::CtrlK,
            'l' => TerminalKey::CtrlL,
            'n' => TerminalKey::CtrlN,
            'p' => TerminalKey::CtrlP,
            'r' => TerminalKey::CtrlR,
            'u' => TerminalKey::CtrlU,
            'w' => TerminalKey::CtrlW,
            'y' => TerminalKey::CtrlY,
            _ => TerminalKey::Ignore,
        },
        KeyCode::Char(character) if alt => match character.to_ascii_lowercase() {
            'b' => TerminalKey::AltB,
            'f' => TerminalKey::AltF,
            'y' => TerminalKey::AltY,
            _ => TerminalKey::Ignore,
        },
        KeyCode::Char(character) => TerminalKey::Text {
            value: character.to_string(),
            framing: TextFraming::Unframed,
        },
        _ => TerminalKey::Ignore,
    }
}

/// A bracketed paste as a [`TerminalKey`], sanitized.
#[must_use]
pub fn terminal_key_from_paste(text: &str) -> TerminalKey {
    TerminalKey::Text {
        value: sanitize_pasted_text(text),
        framing: TextFraming::BracketedPaste,
    }
}

/// The usage figures an assistant-response header shows (eve's `AssistantResponseStats`).
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct AssistantResponseStats {
    /// The turn's total token count, when known.
    pub total_tokens: Option<u64>,
    /// The response's own token count, when known.
    pub output_tokens: Option<u64>,
    /// The response's throughput, when the turn was timed.
    pub tokens_per_second: Option<f64>,
}

/// One turn's token flow, as the turn bar and coda show it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TokenFlow {
    /// Prompt tokens.
    pub input_tokens: u64,
    /// Response tokens.
    pub output_tokens: u64,
    /// The model's context window, when `--context-size` named one.
    pub context_size: Option<u64>,
}

/// eve's `formatCompactTokenCount`: a `394.4K`-style compact count — plain below 1000, then K/M
/// with one trimmed decimal.
#[must_use]
pub fn format_compact_token_count(count: u64) -> String {
    if count < 1_000 {
        return count.to_string();
    }
    let (scaled, suffix) = if count < 1_000_000 {
        (count as f64 / 1_000.0, "K")
    } else {
        (count as f64 / 1_000_000.0, "M")
    };
    let fixed = format!("{scaled:.1}");
    let trimmed = fixed.strip_suffix(".0").unwrap_or(&fixed);
    format!("{trimmed}{suffix}")
}

/// eve's `formatTurnDuration`: a turn's wall-clock duration for the end-of-turn stats line —
/// `42s`, `3min 24s`, `1h 12min`.
///
/// Sub-second turns round up to `1s`: a `0s` coda would read as a measurement error.
#[must_use]
pub fn format_turn_duration(elapsed_ms: i64) -> String {
    let total_seconds = ((elapsed_ms as f64 / 1_000.0).round() as i64).max(1);
    let seconds = total_seconds % 60;
    let total_minutes = total_seconds / 60;
    if total_minutes == 0 {
        return format!("{seconds}s");
    }
    let minutes = total_minutes % 60;
    let hours = total_minutes / 60;
    if hours == 0 {
        return if seconds == 0 {
            format!("{minutes}min")
        } else {
            format!("{minutes}min {seconds}s")
        };
    }
    if minutes == 0 {
        format!("{hours}h")
    } else {
        format!("{hours}h {minutes}min")
    }
}

/// eve's `formatContextPercentage`: the context-fill percentage of the input side, when the
/// context window is known and positive.
#[must_use]
pub fn format_context_percentage(tokens: u64, context_size: Option<u64>) -> Option<String> {
    let context_size = context_size?;
    if context_size == 0 {
        return None;
    }
    let percentage = ((tokens as f64 / context_size as f64) * 100.0).round() as i64;
    Some(format!("{}%", format_thousands(percentage)))
}

/// eve's `formatTokenFlow`: the turn bar and coda's token-flow segment — `↑ 394.4K ↓ 4.3K`,
/// input (prompt) tokens up, output tokens down.
///
/// A known `--context-size` appends the context-fill percentage of the input side.
#[must_use]
pub fn format_token_flow(flow: TokenFlow, arrow_up: &str, arrow_down: &str) -> String {
    let up = format_compact_token_count(flow.input_tokens);
    let down = format_compact_token_count(flow.output_tokens);
    let base = format!("{arrow_up} {up} {arrow_down} {down}");
    match format_context_percentage(flow.input_tokens, flow.context_size) {
        Some(percentage) => format!("{base} {percentage}"),
        None => base,
    }
}

/// eve's `formatAssistantResponseStats`: the per-response figure named by `mode`.
#[must_use]
pub fn format_assistant_response_stats(
    stats: AssistantResponseStats,
    mode: AssistantResponseStatsMode,
) -> Option<String> {
    match mode {
        AssistantResponseStatsMode::TokensPerSecond => {
            format_tokens_per_second(stats.tokens_per_second)
        }
        // Label output tokens explicitly — the persistent status line below this row already
        // shows the total token count.
        AssistantResponseStatsMode::Tokens => stats
            .output_tokens
            .map(|tokens| format!("{} output tokens", format_thousands(tokens as i64))),
    }
}

/// eve's `formatTokensPerSecond`.
#[must_use]
pub fn format_tokens_per_second(tokens_per_second: Option<f64>) -> Option<String> {
    tokens_per_second.map(|value| format!("{} tok/s", format_number(value)))
}

/// eve's `formatNumber`: an integer gets thousands separators; anything else keeps at most one
/// fractional digit.
#[must_use]
pub fn format_number(value: f64) -> String {
    if value.fract() == 0.0 && value.is_finite() {
        return format_thousands(value as i64);
    }
    let rounded = (value * 10.0).round() / 10.0;
    if rounded.fract() == 0.0 {
        format_thousands(rounded as i64)
    } else {
        let whole = rounded.trunc() as i64;
        let fraction = ((rounded - rounded.trunc()).abs() * 10.0).round() as i64;
        format!("{}.{fraction}", format_thousands(whole))
    }
}

/// `Number#toLocaleString()` for the default locale: thousands separated by commas.
#[must_use]
pub fn format_thousands(value: i64) -> String {
    let negative = value < 0;
    let digits = value.unsigned_abs().to_string();
    let mut out = String::with_capacity(digits.len() + digits.len() / 3 + 1);
    for (index, character) in digits.chars().enumerate() {
        if index > 0 && (digits.len() - index).is_multiple_of(3) {
            out.push(',');
        }
        out.push(character);
    }
    if negative { format!("-{out}") } else { out }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pastes_keep_newlines_and_tabs_and_drop_controls() {
        assert_eq!(
            sanitize_pasted_text("a\r\nb\rc\td\u{1}e"),
            "a\nb\nc\td e".replace(' ', "")
        );
        assert_eq!(sanitize_pasted_text("x\u{7f}y"), "xy");
    }

    #[test]
    fn incomplete_frames_are_recognized() {
        assert!(is_incomplete_paste("\u{1b}[200~abc"));
        assert!(!is_incomplete_paste("\u{1b}[200~abc\u{1b}[201~"));
        assert!(!is_incomplete_paste("abc"));
        assert_eq!(strip_paste_start("\u{1b}[200~abc"), "abc");
        assert!(is_incomplete_osc("\u{1b}]11;rgb:0"));
        assert!(!is_incomplete_osc("\u{1b}]11;rgb:0\u{7}"));
    }

    #[test]
    fn prompt_text_loses_control_characters() {
        assert_eq!(strip_prompt_control_characters("a\u{1}b\u{7f}c"), "abc");
    }

    #[test]
    fn readline_bindings_map_to_their_keys() {
        let ctrl = |c: char| KeyEvent::new(KeyCode::Char(c), KeyModifiers::CONTROL);
        assert_eq!(terminal_key_from_event(ctrl('a')), TerminalKey::CtrlA);
        assert_eq!(terminal_key_from_event(ctrl('w')), TerminalKey::CtrlW);
        assert_eq!(terminal_key_from_event(ctrl('c')), TerminalKey::CtrlC);
        assert_eq!(
            terminal_key_from_event(KeyEvent::new(KeyCode::Char('b'), KeyModifiers::ALT)),
            TerminalKey::AltB
        );
        assert_eq!(
            terminal_key_from_event(KeyEvent::new(KeyCode::Enter, KeyModifiers::SHIFT)),
            TerminalKey::Newline
        );
        assert_eq!(
            terminal_key_from_event(KeyEvent::new(KeyCode::Enter, KeyModifiers::NONE)),
            TerminalKey::Enter
        );
        assert_eq!(
            terminal_key_from_event(KeyEvent::new(KeyCode::Char('x'), KeyModifiers::NONE)),
            TerminalKey::Text {
                value: "x".into(),
                framing: TextFraming::Unframed
            }
        );
    }

    #[test]
    fn upstream_terminal_editing_alt_backspace_is_distinct_from_plain_backspace() {
        let alt = terminal_key_from_event(KeyEvent::new(KeyCode::Backspace, KeyModifiers::ALT));
        let plain = terminal_key_from_event(KeyEvent::new(KeyCode::Backspace, KeyModifiers::NONE));
        assert_ne!(alt, plain, "Option/Alt must survive terminal event mapping");
        assert_eq!(plain, TerminalKey::Backspace);
        assert_eq!(
            terminal_key_from_event(KeyEvent::new(KeyCode::Delete, KeyModifiers::NONE)),
            TerminalKey::Delete
        );
    }

    #[test]
    fn upstream_terminal_editing_normalizes_supported_decoder_forms() {
        for event in [
            KeyEvent::new(KeyCode::Backspace, KeyModifiers::ALT),
            KeyEvent::new(
                KeyCode::Char('h'),
                KeyModifiers::ALT | KeyModifiers::CONTROL,
            ),
            KeyEvent::new(KeyCode::Char('\u{8}'), KeyModifiers::ALT),
        ] {
            let key = terminal_key_from_event(event);
            let edited = crate::line_editor::apply_line_editor_key(
                &crate::line_editor::line_of("one two"),
                &key,
                crate::line_editor::LineEditorOptions::default(),
            )
            .expect("decoded Alt deletion is an edit");
            assert_eq!(edited.text(), "one ", "{event:?}");
        }
        // Plain Ctrl+H and a non-Alt BS character are not Alt word deletion.
        assert_eq!(
            terminal_key_from_event(KeyEvent::new(KeyCode::Char('h'), KeyModifiers::CONTROL)),
            TerminalKey::Ignore
        );
        assert_ne!(
            terminal_key_from_event(KeyEvent::new(KeyCode::Char('\u{8}'), KeyModifiers::NONE)),
            terminal_key_from_event(KeyEvent::new(KeyCode::Backspace, KeyModifiers::ALT))
        );
    }

    /// The ordinary Unix suite drives all source terminal forms through fresh fixture PTYs.
    /// Python's standard library is part of the Adam ARC runner baseline (runner-canary.yml).
    #[cfg(unix)]
    #[expect(
        clippy::disallowed_methods,
        reason = "Wall-clock naming for isolated test fixtures, never a durable workflow body"
    )]
    #[test]
    fn upstream_terminal_editing_pty_protocols() {
        struct FixtureDirectory(std::path::PathBuf);
        impl Drop for FixtureDirectory {
            fn drop(&mut self) {
                if let Err(error) = std::fs::remove_dir_all(&self.0) {
                    eprintln!("could not remove owned PTY fixture directory: {error}");
                }
            }
        }
        let unique = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let directory = std::env::temp_dir().join(format!(
            "adam-terminal-protocol-{}-{unique}",
            std::process::id()
        ));
        std::fs::create_dir(&directory).expect("reserve owned PTY fixture directory");
        let directory = FixtureDirectory(directory);
        let output = std::process::Command::new("python3")
            .arg(concat!(
                env!("CARGO_MANIFEST_DIR"),
                "/tests/terminal_protocol_pty.py"
            ))
            .arg(std::env::current_exe().expect("current library test executable"))
            .arg(directory.0.join("cases"))
            .output()
            .expect("Python3 standard library is required for the Unix PTY regression");
        assert!(
            output.status.success(),
            "bounded six-form PTY regression failed:\n{}\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr),
        );
    }

    /// Explicit PTY child probe for the real pinned crossterm decoder. The parent regression
    /// supplies only synthetic key bytes on a fresh PTY; an ordinary direct entry is inactive.
    #[cfg(unix)]
    #[expect(
        clippy::disallowed_methods,
        reason = "Explicit synthetic PTY test selection, never a durable workflow body"
    )]
    #[test]
    fn upstream_terminal_editing_host_event_probe() {
        use std::io::Write;
        match std::env::var("ADAM_TUI_TERMINAL_EDITING_PROBE") {
            Err(std::env::VarError::NotPresent) => {
                eprintln!("PTY probe inactive; no terminal effects");
                return;
            }
            Ok(value) if value == "1" => {}
            _ => panic!("invalid explicit terminal probe selection"),
        }
        struct RawMode;
        impl Drop for RawMode {
            fn drop(&mut self) {
                let _ = crossterm::terminal::disable_raw_mode();
            }
        }
        crossterm::terminal::enable_raw_mode().expect("fresh fixture PTY");
        let _raw = RawMode;
        println!("ADAM_PTY_READY");
        std::io::stdout().flush().unwrap();
        use futures::StreamExt;
        let mut events = crate::terminal_input::host_event_stream();
        let event = futures::executor::block_on(events.next())
            .expect("host event stream remains open")
            .expect("decoder read");
        println!("ADAM_PTY_DECODED {event:?}");
        let crossterm::event::Event::Key(event) = event else {
            panic!("expected key")
        };
        let key = terminal_key_from_event(event);
        let edited = crate::line_editor::apply_line_editor_key(
            &crate::line_editor::line_of("one two"),
            &key,
            crate::line_editor::LineEditorOptions::default(),
        )
        .expect("word deletion edit");
        println!("ADAM_PTY_EDIT {:?}", edited.text());
        assert_eq!(edited.text(), "one ");
    }

    #[test]
    fn compact_counts_match_eve() {
        assert_eq!(format_compact_token_count(0), "0");
        assert_eq!(format_compact_token_count(938), "938");
        assert_eq!(format_compact_token_count(999), "999");
        // Exactly 1000 crosses into the K branch, and `.0` is trimmed.
        assert_eq!(format_compact_token_count(1_000), "1K");
        assert_eq!(format_compact_token_count(1_200), "1.2K");
        assert_eq!(format_compact_token_count(15_400), "15.4K");
        assert_eq!(format_compact_token_count(394_400), "394.4K");
        assert_eq!(format_compact_token_count(1_000_000), "1M");
        assert_eq!(format_compact_token_count(1_400_000), "1.4M");
    }

    #[test]
    fn durations_match_eve() {
        // A sub-second turn rounds up: a `0s` coda would read as a measurement error.
        assert_eq!(format_turn_duration(0), "1s");
        assert_eq!(format_turn_duration(420), "1s");
        assert_eq!(format_turn_duration(42_000), "42s");
        assert_eq!(format_turn_duration(204_000), "3min 24s");
        assert_eq!(format_turn_duration(180_000), "3min");
        assert_eq!(format_turn_duration(4_320_000), "1h 12min");
        assert_eq!(format_turn_duration(3_600_000), "1h");
    }

    #[test]
    fn thousands_separators_match_to_locale_string() {
        assert_eq!(format_thousands(0), "0");
        assert_eq!(format_thousands(999), "999");
        assert_eq!(format_thousands(1_000), "1,000");
        assert_eq!(format_thousands(1_234_567), "1,234,567");
        assert_eq!(format_thousands(-4_200), "-4,200");
    }

    #[test]
    fn numbers_keep_at_most_one_fractional_digit() {
        assert_eq!(format_number(42.0), "42");
        assert_eq!(format_number(1_234.0), "1,234");
        assert_eq!(format_number(42.44), "42.4");
        assert_eq!(format_number(42.46), "42.5");
    }

    #[test]
    fn response_stats_follow_the_mode() {
        let stats = AssistantResponseStats {
            total_tokens: Some(4_200),
            output_tokens: Some(1_234),
            tokens_per_second: Some(42.0),
        };
        assert_eq!(
            format_assistant_response_stats(stats, AssistantResponseStatsMode::Tokens),
            Some("1,234 output tokens".into())
        );
        assert_eq!(
            format_assistant_response_stats(stats, AssistantResponseStatsMode::TokensPerSecond),
            Some("42 tok/s".into())
        );
        // Each mode reads its own field, so a missing one yields nothing rather than a zero.
        let empty = AssistantResponseStats::default();
        assert_eq!(
            format_assistant_response_stats(empty, AssistantResponseStatsMode::Tokens),
            None
        );
        assert_eq!(
            format_assistant_response_stats(empty, AssistantResponseStatsMode::TokensPerSecond),
            None
        );
    }

    #[test]
    fn token_flow_uses_the_theme_arrows_and_appends_context_fill() {
        let flow = TokenFlow {
            input_tokens: 394_400,
            output_tokens: 4_300,
            context_size: None,
        };
        assert_eq!(
            format_token_flow(flow, "\u{2191}", "\u{2193}"),
            "\u{2191} 394.4K \u{2193} 4.3K"
        );
        let flow = TokenFlow {
            context_size: Some(1_000_000),
            ..flow
        };
        assert_eq!(
            format_token_flow(flow, "\u{2191}", "\u{2193}"),
            "\u{2191} 394.4K \u{2193} 4.3K 39%"
        );
    }

    #[test]
    fn context_percentage_needs_a_positive_window() {
        assert_eq!(format_context_percentage(50, Some(200)), Some("25%".into()));
        assert_eq!(format_context_percentage(50, Some(0)), None);
        assert_eq!(format_context_percentage(50, None), None);
    }
}

#[cfg(test)]
mod eve_tests;
